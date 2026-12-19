import hashlib
import json
from pathlib import Path
import uuid

from .merge import upsert_member
from .storage import transaction, utc_now


def _read_json(path: Path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        raise ValueError(f"unreadable_export:{path.name}") from None


def ingest_directory(data_dir: str | Path, tenant_id: str) -> dict:
    directory = Path(data_dir)
    pages = sorted(directory.glob("members_page_*.json"), key=lambda p: int(p.stem.rsplit("_", 1)[1]))
    if not pages:
        raise ValueError("no_member_pages")
    page_data = []
    expected_pages = None
    for expected_page, path in enumerate(pages, start=1):
        envelope = _read_json(path)
        if not isinstance(envelope, dict) or not isinstance(envelope.get("data"), list):
            raise ValueError(f"invalid_page:{path.name}")
        if envelope.get("page") != expected_page:
            raise ValueError("missing_or_out_of_order_page")
        expected_pages = expected_pages or envelope.get("total_pages")
        if envelope.get("total_pages") != expected_pages:
            raise ValueError("inconsistent_total_pages")
        page_data.extend((record, envelope.get("snapshot_date")) for record in envelope["data"])
    if len(pages) != expected_pages:
        raise ValueError("incomplete_page_set")

    claims_path = directory / "recent_claims.json"
    claims = _read_json(claims_path).get("data", []) if claims_path.exists() else []
    run_id = str(uuid.uuid4())
    started = utc_now()
    counts = {"received": len(page_data), "inserted": 0, "updated": 0, "unchanged": 0, "rejected": 0}
    with transaction() as conn:
        conn.execute(
            """INSERT INTO ingest_runs
                (tenant_id, run_id, started_at, status, received)
                VALUES (?, ?, ?, 'running', ?)""",
            (tenant_id, run_id, started, counts["received"]),
        )

    with transaction() as conn:
        for record, snapshot_date in page_data:
            try:
                result = upsert_member(conn, tenant_id, record, snapshot_date)
                counts[result] += 1
            except ValueError as exc:
                counts["rejected"] += 1
                conn.execute(
                    """INSERT INTO rejected_records
                        (tenant_id, rejection_id, run_id, reason, rejected_at)
                        VALUES (?, ?, ?, ?, ?)""",
                    (tenant_id, str(uuid.uuid4()), run_id, str(exc), utc_now()),
                )
        for claim in claims:
            if not isinstance(claim, dict):
                continue
            required = ("mbr_id", "code", "service_date", "received_date")
            if any(not isinstance(claim.get(field), str) or not claim[field].strip() for field in required):
                continue
            raw_id = "|".join(claim[field] for field in required)
            claim_id = hashlib.sha256(raw_id.encode("utf-8")).hexdigest()
            conn.execute(
                """INSERT INTO claims
                    (tenant_id, claim_id, source_member_id, code, service_date, received_date, note)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (tenant_id, claim_id) DO NOTHING""",
                (
                    tenant_id, claim_id, claim["mbr_id"], claim["code"],
                    claim["service_date"], claim["received_date"], claim.get("note"),
                ),
            )
        conn.execute(
            """UPDATE ingest_runs SET completed_at=?, status='completed',
                received=?, inserted=?, updated=?, unchanged=?, rejected=?
                WHERE tenant_id=? AND run_id=?""",
            (
                utc_now(), counts["received"], counts["inserted"], counts["updated"],
                counts["unchanged"], counts["rejected"], tenant_id, run_id,
            ),
        )
    return {"run_id": run_id, **counts}
