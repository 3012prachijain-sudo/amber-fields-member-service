import hashlib
import hmac
import json
import logging
import os
import re
import time
import uuid
from html import escape

from fastapi import FastAPI, Header, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

from .ingest import ingest_directory
from .merge import (
    TODAY_SNAPSHOT_DATE,
    find_identity_candidates,
    is_contactable,
    priority_key,
    row_to_member,
    today_member_projection,
    today_priority_key,
)
from .storage import (
    connect,
    initialize,
    lock_outcome_idempotency_key,
    transaction,
    utc_now,
    uses_postgres,
)


SESSION_COOKIE = "af_session"
SESSION_IDLE_SECONDS = 15 * 60
TENANT_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
ACTOR_RE = re.compile(r"^[A-Za-z0-9._@-]{1,80}$")
logger = logging.getLogger("amber_fields")
logger.setLevel(logging.INFO)
if not logger.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(message)s"))
    logger.addHandler(handler)
    logger.propagate = False
app = FastAPI(title="Amber Fields Member Service", version="1.0.0")


class SessionRequest(BaseModel):
    actor_id: str = Field(min_length=1, max_length=80)


class ContactRequest(BaseModel):
    record_id: str = Field(min_length=1, max_length=64)
    outcome: str = Field(min_length=1, max_length=40)


def _bool_env(name: str, default: bool = False) -> bool:
    return os.getenv(name, str(default)).casefold() in {"1", "true", "yes"}


def _tenant_tokens() -> dict[str, str]:
    try:
        tokens = json.loads(os.getenv("TENANT_TOKENS", "{}"))
    except json.JSONDecodeError:
        raise HTTPException(status_code=503, detail="authentication is not configured") from None
    if not isinstance(tokens, dict):
        raise HTTPException(status_code=503, detail="authentication is not configured")
    return {str(k): str(v) for k, v in tokens.items() if isinstance(v, str) and v}


def _hash(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _valid_session(request: Request):
    raw_session = request.cookies.get(SESSION_COOKIE)
    if not raw_session:
        return None
    session_hash = _hash(raw_session)
    now = int(time.time())
    with transaction() as conn:
        row = conn.execute(
            "SELECT tenant_id, actor_id, last_seen_at FROM app_sessions WHERE session_hash=?",
            (session_hash,),
        ).fetchone()
        if row is None:
            return None
        if now - row["last_seen_at"] > SESSION_IDLE_SECONDS:
            conn.execute("DELETE FROM app_sessions WHERE session_hash=?", (session_hash,))
            return None
        conn.execute("UPDATE app_sessions SET last_seen_at=? WHERE session_hash=?", (now, session_hash))
    return {"tenant_id": row["tenant_id"], "actor_id": row["actor_id"], "session_hash": session_hash}


@app.on_event("startup")
def startup():
    initialize()


@app.middleware("http")
async def session_and_safe_access_logging(request: Request, call_next):
    public = request.url.path in {"/healthz", "/readyz", "/docs", "/openapi.json", "/redoc"}
    session_bootstrap = request.url.path == "/sessions" and request.method == "POST"
    if not public and not session_bootstrap:
        try:
            session = _valid_session(request)
        except Exception:
            logger.error(json.dumps({"event": "session_check_failed"}))
            return JSONResponse(status_code=503, content={"detail": "service temporarily unavailable"})
        if session is None:
            return JSONResponse(status_code=401, content={"detail": "valid session required"})
        request.state.session = session

    started = time.monotonic()
    try:
        response = await call_next(request)
    except Exception:
        route = request.scope.get("route")
        route_path = getattr(route, "path", "unmatched")
        logger.error(json.dumps({
            "event": "request_failed", "method": request.method, "route": route_path,
        }))
        return JSONResponse(status_code=500, content={"detail": "internal server error"})

    route = request.scope.get("route")
    route_path = getattr(route, "path", "unmatched")
    elapsed_ms = round((time.monotonic() - started) * 1000, 2)
    logger.info(json.dumps({
        "event": "request_completed", "method": request.method, "route": route_path,
        "status": response.status_code, "duration_ms": elapsed_ms,
    }))
    if not public and not session_bootstrap and hasattr(request.state, "session"):
        session = request.state.session
        response.set_cookie(
            SESSION_COOKIE, request.cookies.get(SESSION_COOKIE, ""),
            max_age=SESSION_IDLE_SECONDS, httponly=True, secure=_bool_env("COOKIE_SECURE"),
            samesite="strict", path="/",
        )
        path_params = request.scope.get("path_params", {})
        resource_id = path_params.get("record_id")
        with transaction() as conn:
            conn.execute(
                """INSERT INTO audit_events
                    (tenant_id, event_id, actor_id, action, resource_type, resource_ref_hash, occurred_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (
                    session["tenant_id"], str(uuid.uuid4()), session["actor_id"],
                    f"{request.method} {route_path}", "member" if resource_id else "service",
                    _hash(f"{session['tenant_id']}:{resource_id}") if resource_id else None,
                    utc_now(),
                ),
            )
    return response


@app.exception_handler(RequestValidationError)
async def validation_error_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(status_code=422, content={"detail": "invalid request"})


@app.get("/healthz")
def healthz():
    return {"status": "ok"}


@app.get("/readyz")
def readyz():
    try:
        with connect() as conn:
            conn.execute("SELECT 1 FROM members LIMIT 1").fetchone()
        return {"status": "ready"}
    except Exception:
        return JSONResponse(status_code=503, content={"status": "not_ready"})


@app.post("/sessions")
def create_session(
    payload: SessionRequest,
    response: Response,
    x_tenant_id: str = Header(..., alias="X-Tenant-ID"),
    authorization: str | None = Header(default=None),
):
    if not TENANT_RE.fullmatch(x_tenant_id):
        raise HTTPException(status_code=400, detail="invalid tenant")
    actor_id = payload.actor_id.strip()
    if not ACTOR_RE.fullmatch(actor_id):
        raise HTTPException(status_code=400, detail="actor_id must be a non-identifying staff handle")
    provided = authorization.removeprefix("Bearer ").strip() if authorization and authorization.startswith("Bearer ") else ""
    expected = _tenant_tokens().get(x_tenant_id)
    if not expected or not hmac.compare_digest(provided, expected):
        raise HTTPException(status_code=401, detail="invalid tenant credentials")
    raw_session = uuid.uuid4().hex + uuid.uuid4().hex
    now = int(time.time())
    with transaction() as conn:
        conn.execute(
            """INSERT INTO app_sessions (session_hash, tenant_id, actor_id, created_at, last_seen_at)
                VALUES (?, ?, ?, ?, ?)""",
            (_hash(raw_session), x_tenant_id, actor_id, now, now),
        )
        conn.execute(
            """INSERT INTO audit_events
                (tenant_id, event_id, actor_id, action, resource_type, resource_ref_hash, occurred_at)
                VALUES (?, ?, ?, 'POST /sessions', 'session', NULL, ?)""",
            (x_tenant_id, str(uuid.uuid4()), actor_id, utc_now()),
        )
    response.set_cookie(
        SESSION_COOKIE, raw_session, max_age=SESSION_IDLE_SECONDS, httponly=True,
        secure=_bool_env("COOKIE_SECURE"), samesite="strict", path="/",
    )
    return {"tenant_id": x_tenant_id, "actor_id": actor_id, "expires_in_seconds": SESSION_IDLE_SECONDS}


@app.delete("/sessions")
def delete_session(request: Request, response: Response):
    raw_session = request.cookies.get(SESSION_COOKIE)
    if raw_session:
        with transaction() as conn:
            conn.execute("DELETE FROM app_sessions WHERE session_hash=?", (_hash(raw_session),))
    response.delete_cookie(SESSION_COOKIE, path="/", httponly=True, secure=_bool_env("COOKIE_SECURE"), samesite="strict")
    return {"status": "signed_out"}


def _tenant(request: Request) -> str:
    return request.state.session["tenant_id"]


def _member_row(tenant_id: str, record_id: str):
    with connect() as conn:
        return conn.execute(
            "SELECT * FROM members WHERE tenant_id=? AND record_id=?",
            (tenant_id, record_id),
        ).fetchone()


@app.get("/members/{record_id}")
def get_member(record_id: str, request: Request):
    row = _member_row(_tenant(request), record_id)
    if row is None:
        raise HTTPException(status_code=404, detail="member not found")
    return row_to_member(row)


def _contactable_rows(tenant_id: str, care_manager: str, limit: int | None):
    with connect() as conn:
        rows = conn.execute(
            """SELECT * FROM members WHERE tenant_id=? AND care_manager=?
                AND opted_out=0 AND lower(coalesce(enrollment_status, ''))!='deceased'
                AND hard_deleted=0
                AND phone IS NOT NULL AND trim(phone)!=''""",
            (tenant_id, care_manager),
        ).fetchall()
    rows = [r for r in rows if is_contactable(dict(r))[0] and json.loads(r["open_gaps"])]
    rows.sort(key=priority_key)
    return rows[:limit] if limit is not None else rows


@app.get("/members")
def search_members(request: Request, care_manager: str, limit: int = 100):
    if not care_manager.strip() or len(care_manager) > 100 or not 1 <= limit <= 500:
        raise HTTPException(status_code=400, detail="invalid search filters")
    rows = _contactable_rows(_tenant(request), care_manager, limit)
    return {"items": [row_to_member(row) for row in rows], "count": len(rows)}


@app.get("/worklist")
def worklist(request: Request, care_manager: str, limit: int = 50):
    if not care_manager.strip() or len(care_manager) > 100 or not 1 <= limit <= 500:
        raise HTTPException(status_code=400, detail="invalid worklist filters")
    rows = _contactable_rows(_tenant(request), care_manager, limit)
    return {
        "items": [row_to_member(row) for row in rows],
        "count": len(rows),
        "priority_order": ["risk_tier_desc", "open_gap_count_desc", "oldest_or_no_contact_first"],
    }


@app.get("/today")
def today(request: Request, care_manager: str):
    if not care_manager.strip() or len(care_manager) > 100:
        raise HTTPException(status_code=400, detail="invalid worklist filters")
    rows = _contactable_rows(_tenant(request), care_manager, None)
    rows.sort(key=today_priority_key)
    rows = rows[:20]
    return {
        "items": [today_member_projection(row) for row in rows],
        "count": len(rows),
        "snapshot_date": TODAY_SNAPSHOT_DATE.isoformat(),
        "urgent_window_days": 29,
        "priority_order": [
            "risk_tier_desc",
            "open_gap_count_desc",
            "urgent_gap_count_desc",
            "oldest_or_no_contact_first",
            "record_id_asc",
        ],
    }


@app.post("/outcomes")
def create_outcome(
    payload: ContactRequest,
    request: Request,
    idempotency_key: str = Header(..., alias="Idempotency-Key"),
):
    if not re.fullmatch(r"[A-Za-z0-9._:-]{8,128}", idempotency_key):
        raise HTTPException(status_code=400, detail="invalid idempotency key")
    if payload.outcome not in {
        "reached", "voicemail", "wrong_number", "declined", "scheduled", "no_answer", "left_message",
    }:
        raise HTTPException(status_code=400, detail="unsupported contact outcome")
    tenant_id = _tenant(request)
    now = utc_now()
    actor_id = request.state.session["actor_id"]
    error = None
    result = None
    with transaction() as conn:
        lock_outcome_idempotency_key(conn, tenant_id, idempotency_key)
        existing_outcome = conn.execute(
            "SELECT * FROM contact_outcomes WHERE tenant_id=? AND idempotency_key=?",
            (tenant_id, idempotency_key),
        ).fetchone()
        if existing_outcome:
            if existing_outcome["record_id"] != payload.record_id or existing_outcome["outcome"] != payload.outcome:
                error = (409, "idempotency key already used for a different outcome")
            else:
                result = {
                    "outcome_id": existing_outcome["outcome_id"],
                    "outcome": existing_outcome["outcome"],
                    "created_at": existing_outcome["created_at"],
                    "replayed": True,
                }
        else:
            member_query = "SELECT * FROM members WHERE tenant_id=? AND record_id=?"
            if uses_postgres():
                member_query += " FOR UPDATE"
            row = conn.execute(member_query, (tenant_id, payload.record_id)).fetchone()
            if row is None:
                error = (404, "member not found")
            elif not is_contactable(dict(row))[0]:
                error = (409, "member is not contactable")
            else:
                outcome_id = str(uuid.uuid4())
                conn.execute(
                    """INSERT INTO contact_outcomes
                        (tenant_id, outcome_id, record_id, idempotency_key, actor_id, outcome, created_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?)""",
                    (tenant_id, outcome_id, payload.record_id, idempotency_key, actor_id, payload.outcome, now),
                )
                conn.execute(
                    """UPDATE members SET last_contact_at=?, last_contact_outcome=?, updated_at=?
                        WHERE tenant_id=? AND record_id=?""",
                    (now, payload.outcome, now, tenant_id, payload.record_id),
                )
                result = {
                    "outcome_id": outcome_id, "outcome": payload.outcome,
                    "created_at": now, "replayed": False,
                }
        conn.execute(
            """INSERT INTO audit_events
                (tenant_id, event_id, actor_id, action, resource_type, resource_ref_hash, occurred_at)
                VALUES (?, ?, ?, 'POST /outcomes', 'member', ?, ?)""",
            (
                tenant_id, str(uuid.uuid4()), actor_id,
                _hash(f"{tenant_id}:{payload.record_id}"), now,
            ),
        )
    if error:
        raise HTTPException(status_code=error[0], detail=error[1])
    return result


@app.post("/admin/ingest")
def admin_ingest(request: Request):
    result = ingest_directory(os.getenv("DATA_DIR", "data"), _tenant(request))
    return result


def _status(tenant_id: str) -> dict:
    with connect() as conn:
        counts = conn.execute(
            """SELECT count(*) AS total,
                sum(CASE WHEN opted_out=0 AND lower(coalesce(enrollment_status,''))!='deceased'
                    AND hard_deleted=0 AND phone IS NOT NULL AND trim(phone)!='' AND open_gaps!='[]'
                    THEN 1 ELSE 0 END) AS eligible
                FROM members WHERE tenant_id=?""",
            (tenant_id,),
        ).fetchone()
        last_run = conn.execute(
            """SELECT run_id, started_at, completed_at, status, received, inserted, updated, unchanged, rejected
                FROM ingest_runs WHERE tenant_id=? ORDER BY started_at DESC LIMIT 1""",
            (tenant_id,),
        ).fetchone()
        rejected = conn.execute(
            "SELECT count(*) AS count FROM rejected_records WHERE tenant_id=?",
            (tenant_id,),
        ).fetchone()["count"]
    return {
        "member_count": counts["total"] or 0,
        "contactable_gap_count": counts["eligible"] or 0,
        "rejected_record_count": rejected,
        "last_run": dict(last_run) if last_run else None,
    }


@app.get("/admin/status")
def admin_status(request: Request):
    state = _status(_tenant(request))
    with connect() as conn:
        state["identity_review_candidate_groups"] = len(find_identity_candidates(conn, _tenant(request)))
    return state


@app.get("/admin/identity-candidates")
def identity_candidates(request: Request):
    with connect() as conn:
        return {"items": find_identity_candidates(conn, _tenant(request))}


@app.get("/admin", response_class=HTMLResponse)
def admin_view(request: Request):
    state = _status(_tenant(request))
    last_run = escape(json.dumps(state["last_run"], ensure_ascii=True) if state["last_run"] else "No ingest run")
    return f"""<!doctype html><html lang="en"><meta charset="utf-8"><title>Ingest status</title>
    <body><main><h1>Amber Fields ingest status</h1>
    <p>Members loaded: <strong>{state['member_count']}</strong></p>
    <p>Contactable members with gaps: <strong>{state['contactable_gap_count']}</strong></p>
    <p>Rejected records: <strong>{state['rejected_record_count']}</strong></p>
    <p>Last run: <code>{last_run}</code></p></main></body></html>"""


@app.exception_handler(Exception)
async def unhandled_error_handler(request: Request, exc: Exception):
    logger.error(json.dumps({
        "event": "unhandled_error", "method": request.method,
        "route": getattr(request.scope.get("route"), "path", "unmatched"),
    }))
    return JSONResponse(status_code=500, content={"detail": "internal server error"})
