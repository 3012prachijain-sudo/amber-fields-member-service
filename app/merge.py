import json
import unicodedata
from datetime import date, datetime, timezone

from .storage import canonical_json, new_record_id, parse_event_time, utc_now


OPT_OUT_TRUE = {"y", "yes", "true", "1"}
OPT_OUT_FALSE = {"n", "no", "false", "0"}
GAPS = {"GSD", "EED"}
TODAY_SNAPSHOT_DATE = date(2026, 12, 16)
NICKNAMES = {
    "bill": "william", "billy": "william", "will": "william",
    "bob": "robert", "bobby": "robert",
    "mike": "michael", "mikey": "michael",
    "jim": "james", "jimmy": "james",
    "liz": "elizabeth", "beth": "elizabeth",
    "kate": "katherine", "katie": "katherine", "kathy": "katherine",
}


def _name_key(value: str) -> str:
    decomposed = unicodedata.normalize("NFKD", value.casefold())
    return "".join(char for char in decomposed if not unicodedata.combining(char)).strip()


def find_identity_candidates(conn, tenant_id: str) -> list[dict]:
    rows = conn.execute(
        """SELECT record_id, first_name, last_name, birth_year
            FROM members WHERE tenant_id=?""",
        (tenant_id,),
    ).fetchall()
    groups = {}
    for row in rows:
        if not row["first_name"] or not row["last_name"] or not row["birth_year"]:
            continue
        first = _name_key(row["first_name"])
        last = _name_key(row["last_name"])
        key = (NICKNAMES.get(first, first), last, row["birth_year"])
        groups.setdefault(key, []).append(row)
    return [
        {
            "basis": "normalized_name_or_nickname_plus_birth_year",
            "confidence": "review_required",
            "reason": "Full date of birth and address are unavailable; do not auto-merge.",
            "members": [
                {"id": row["record_id"], "first_name": row["first_name"], "last_name": row["last_name"], "birth_year": row["birth_year"]}
                for row in matches
            ],
        }
        for matches in groups.values() if len(matches) > 1
    ]


def normalize_opt_out(value):
    if value is None:
        return None
    normalized = str(value).strip().casefold()
    if normalized in OPT_OUT_TRUE:
        return True
    if normalized in OPT_OUT_FALSE:
        return False
    if not normalized:
        return None
    raise ValueError("invalid_opt_out")


def normalize_deletion(record: dict) -> bool:
    value = record.get("hard_deleted", record.get("is_deleted", record.get("deleted")))
    if value is None or value is False or value == 0:
        return False
    if value is True or value == 1:
        return True
    normalized = str(value).strip().casefold()
    if normalized in {"y", "yes", "true", "1", "deleted"}:
        return True
    if normalized in {"n", "no", "false", "0", ""}:
        return False
    raise ValueError("invalid_delete_flag")


def merge_restriction(current, incoming):
    if current is True or incoming is True:
        return True
    if current is False or incoming is False:
        return False
    return None


def is_contactable(member: dict) -> tuple[bool, list[str]]:
    reasons = []
    opted_out = member.get("opted_out", member.get("outreach_opt_out"))
    if opted_out not in (False, 0):
        reasons.append("opt_out_unknown_or_true")
    if member.get("hard_deleted") in (True, 1):
        reasons.append("hard_deleted")
    if str(member.get("enrollment_status") or "").casefold() == "deceased":
        reasons.append("deceased")
    if not member.get("phone"):
        reasons.append("missing_phone")
    return not reasons, reasons


def priority_key(row) -> tuple:
    gaps = json.loads(row["open_gaps"])
    return (
        -(row["risk_tier"] or 0),
        -len(gaps),
        row["last_contact_at"] or "",
        row["record_id"],
    )


def gap_timing(
    gaps: list[str],
    snapshot_date: date = TODAY_SNAPSHOT_DATE,
    end_dates: dict | None = None,
) -> tuple[list[dict], list[str]]:
    timings = []
    data_quality_flags = set()
    for gap in gaps:
        if end_dates is None:
            end_date = date(snapshot_date.year, 12, 31) if gap in GAPS else None
            if end_date is None:
                data_quality_flags.add(f"unknown_gap_end_date:{gap}")
        else:
            raw_end_date = end_dates.get(gap)
            if not raw_end_date:
                end_date = None
                data_quality_flags.add(f"missing_gap_end_date:{gap}")
            else:
                try:
                    end_date = date.fromisoformat(str(raw_end_date))
                except ValueError:
                    end_date = None
                    data_quality_flags.add(f"invalid_gap_end_date:{gap}")

        days_remaining = (end_date - snapshot_date).days if end_date else None
        if days_remaining is not None and days_remaining < 0:
            data_quality_flags.add(f"past_gap_end_date:{gap}")
        timings.append({
            "gap": gap,
            "end_date": end_date.isoformat() if end_date else None,
            "days_remaining": days_remaining,
            "urgent": days_remaining is not None and 0 <= days_remaining <= 29,
        })
    return timings, sorted(data_quality_flags)


def today_priority_key(row, snapshot_date: date = TODAY_SNAPSHOT_DATE) -> tuple:
    gaps = json.loads(row["open_gaps"])
    try:
        source_payload = json.loads(row["source_payload"])
    except (KeyError, TypeError, json.JSONDecodeError):
        source_payload = {}
    configured_end_dates = source_payload.get("gap_end_dates")
    timings, _ = gap_timing(
        gaps,
        snapshot_date,
        configured_end_dates if isinstance(configured_end_dates, dict) else None,
    )
    urgent_count = sum(timing["urgent"] for timing in timings)
    return (
        -(row["risk_tier"] or 0),
        -len(gaps),
        -urgent_count,
        row["last_contact_at"] or "",
        row["record_id"],
    )


def today_member_projection(row, snapshot_date: date = TODAY_SNAPSHOT_DATE) -> dict:
    member = row_to_member(row)
    gaps = member["open_gaps"]
    try:
        source_payload = json.loads(row["source_payload"])
    except (KeyError, TypeError, json.JSONDecodeError):
        source_payload = {}
    configured_end_dates = source_payload.get("gap_end_dates")
    gap_details, data_quality_flags = gap_timing(
        gaps,
        snapshot_date,
        configured_end_dates if isinstance(configured_end_dates, dict) else None,
    )
    member.update({
        "snapshot_date": snapshot_date.isoformat(),
        "gap_timing": gap_details,
        "urgent_gap_count": sum(gap["urgent"] for gap in gap_details),
        "data_quality_flags": data_quality_flags,
    })
    return member


def _validate(record: dict) -> None:
    if not isinstance(record, dict):
        raise ValueError("record_not_object")
    if not isinstance(record.get("mbr_id"), str) or not record["mbr_id"].strip():
        raise ValueError("missing_source_member_id")
    for field in ("first_name", "last_name"):
        if not isinstance(record.get(field), str) or not record[field].strip():
            raise ValueError(f"missing_{field}")
    risk = record.get("risk_tier")
    if risk is not None and (not isinstance(risk, int) or not 1 <= risk <= 4):
        raise ValueError("invalid_risk_tier")
    if not isinstance(record.get("open_gaps", []), list):
        raise ValueError("invalid_open_gaps")
    if any(not isinstance(gap, str) for gap in record.get("open_gaps", [])):
        raise ValueError("invalid_open_gaps")


def _contact_timestamp(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except ValueError:
        return None


def upsert_member(conn, tenant_id: str, record: dict, snapshot_date: str | None) -> str:
    _validate(record)
    source_member_id = record["mbr_id"].strip()
    event_at = parse_event_time(record, snapshot_date)
    opted_out = normalize_opt_out(record.get("outreach_opt_out"))
    hard_deleted = normalize_deletion(record)
    enrollment = str(record.get("enrollment_status") or "").strip().casefold() or None
    if enrollment not in {None, "active", "pending", "deceased"}:
        raise ValueError("invalid_enrollment_status")
    gaps = sorted({gap.strip().upper() for gap in record.get("open_gaps", []) if gap.strip()} & GAPS)
    now = utc_now()
    payload = canonical_json(record)
    current = conn.execute(
        "SELECT * FROM members WHERE tenant_id=? AND source='quillon' AND source_member_id=?",
        (tenant_id, source_member_id),
    ).fetchone()

    if current is None:
        record_id = new_record_id()
        conn.execute(
            """INSERT INTO members (
                tenant_id, record_id, source, source_member_id, first_name, last_name,
                sex, birth_year, preferred_language, phone, care_manager, risk_tier,
                open_gaps, last_contact_at, last_contact_outcome, opted_out,
                enrollment_status, hard_deleted, source_event_at, source_snapshot_date, source_payload,
                created_at, updated_at
            ) VALUES (?, ?, 'quillon', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                tenant_id, record_id, source_member_id, record["first_name"].strip(),
                record["last_name"].strip(), record.get("sex"), record.get("birth_year"),
                record.get("preferred_language"), record.get("phone"), record.get("care_manager"),
                record.get("risk_tier"), canonical_json(gaps), record.get("last_contact_at"),
                record.get("last_contact_outcome"), None if opted_out is None else int(opted_out),
                enrollment, int(hard_deleted), event_at, snapshot_date, payload, now, now,
            ),
        )
        return "inserted"

    same = current["source_payload"] == payload and current["source_event_at"] == event_at
    current_opted_out = None if current["opted_out"] is None else bool(current["opted_out"])
    merged_opt_out = merge_restriction(current_opted_out, opted_out)
    merged_enrollment = "deceased" if current["enrollment_status"] == "deceased" or enrollment == "deceased" else current["enrollment_status"]
    merged_deleted = bool(current["hard_deleted"]) or hard_deleted
    safety_changed = (
        (None if current["opted_out"] is None else bool(current["opted_out"])) != merged_opt_out
        or current["enrollment_status"] != merged_enrollment
        or bool(current["hard_deleted"]) != merged_deleted
    )

    current_event = current["source_event_at"]
    newer = bool(event_at and current_event and event_at > current_event)
    exact_tie = bool(event_at and current_event and event_at == current_event)
    contact_current = _contact_timestamp(current["last_contact_at"])
    contact_incoming = _contact_timestamp(record.get("last_contact_at"))
    keep_incoming_contact = contact_incoming and (not contact_current or contact_incoming > contact_current)

    if same:
        if safety_changed:
            conn.execute(
                """UPDATE members SET opted_out=?, enrollment_status=?, hard_deleted=?, updated_at=?
                    WHERE tenant_id=? AND record_id=?""",
                (None if merged_opt_out is None else int(merged_opt_out), merged_enrollment, int(merged_deleted), now, tenant_id, current["record_id"]),
            )
        return "updated" if safety_changed else "unchanged"
    if newer:
        updated_enrollment = "deceased" if merged_enrollment == "deceased" else enrollment
        conn.execute(
            """UPDATE members SET first_name=?, last_name=?, sex=?, birth_year=?,
                preferred_language=?, phone=?, care_manager=?, risk_tier=?, open_gaps=?,
                last_contact_at=?, last_contact_outcome=?, opted_out=?, enrollment_status=?, hard_deleted=?,
                source_event_at=?, source_snapshot_date=?, source_payload=?, updated_at=?
                WHERE tenant_id=? AND record_id=?""",
            (
                record["first_name"].strip(), record["last_name"].strip(), record.get("sex"),
                record.get("birth_year"), record.get("preferred_language"), record.get("phone"),
                record.get("care_manager"), record.get("risk_tier"), canonical_json(gaps),
                record.get("last_contact_at") if keep_incoming_contact else current["last_contact_at"],
                record.get("last_contact_outcome") if keep_incoming_contact else current["last_contact_outcome"],
                None if merged_opt_out is None else int(merged_opt_out), updated_enrollment, int(merged_deleted),
                event_at, snapshot_date, payload, now, tenant_id, current["record_id"],
            ),
        )
        return "updated"

    if safety_changed or (keep_incoming_contact and current["last_contact_at"] != record.get("last_contact_at")):
        conn.execute(
            """UPDATE members SET opted_out=?, enrollment_status=?, hard_deleted=?, last_contact_at=?,
                last_contact_outcome=?, updated_at=? WHERE tenant_id=? AND record_id=?""",
            (
                None if merged_opt_out is None else int(merged_opt_out), merged_enrollment, int(merged_deleted),
                record.get("last_contact_at") if keep_incoming_contact else current["last_contact_at"],
                record.get("last_contact_outcome") if keep_incoming_contact else current["last_contact_outcome"],
                now, tenant_id, current["record_id"],
            ),
        )
    if exact_tie:
        raise ValueError("conflicting_equal_event_time")
    if event_at is None or current_event is None:
        raise ValueError("missing_event_time_conflict")
    raise ValueError("stale_event")


def row_to_member(row, include_contact: bool = True) -> dict:
    member = {
        "id": row["record_id"],
        "source_member_id": row["source_member_id"],
        "first_name": row["first_name"],
        "last_name": row["last_name"],
        "sex": row["sex"],
        "birth_year": row["birth_year"],
        "preferred_language": row["preferred_language"],
        "phone": row["phone"],
        "care_manager": row["care_manager"],
        "risk_tier": row["risk_tier"],
        "open_gaps": json.loads(row["open_gaps"]),
        "outreach_opt_out": None if row["opted_out"] is None else bool(row["opted_out"]),
        "enrollment_status": row["enrollment_status"],
        "hard_deleted": bool(row["hard_deleted"]),
        "contactable": False,
    }
    if include_contact:
        member["last_contact_at"] = row["last_contact_at"]
        member["last_contact_outcome"] = row["last_contact_outcome"]
    contactable, reasons = is_contactable(member)
    member["contactable"] = contactable
    member["contact_block_reasons"] = reasons
    return member
