"""Authenticated Admin API & Dashboard for Issues, Suggestions, and Feedback."""

from __future__ import annotations

import csv
import hmac
import io
import os
from typing import Any, Dict, Optional

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Response
from fastapi.responses import HTMLResponse, StreamingResponse
from pydantic import BaseModel, Field

from services import feedback_store
from services.feedback_store import FeedbackStorageError

router = APIRouter(tags=["Admin"])


def _require_admin_auth(
    authorization: Optional[str] = Header(default=None),
    x_admin_key: Optional[str] = Header(default=None, alias="X-Admin-Key"),
) -> str:
    configured_key = (os.getenv("ADMIN_API_KEY") or "").strip()
    if not configured_key:
        raise HTTPException(
            status_code=503,
            detail="Admin authentication is not configured on the server (set ADMIN_API_KEY).",
        )

    supplied = ""
    if x_admin_key and x_admin_key.strip():
        supplied = x_admin_key.strip()
    elif authorization and authorization.lower().startswith("bearer "):
        supplied = authorization[7:].strip()

    if not supplied or not hmac.compare_digest(supplied, configured_key):
        raise HTTPException(
            status_code=401,
            detail="Unauthorized: invalid or missing admin credentials.",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return supplied


class StatusUpdateRequest(BaseModel):
    status: str = Field(..., min_length=2, max_length=24)


def _csv_safe_cell(val: Any) -> str:
    text = "" if val is None else str(val)
    if text and text[0] in ("=", "+", "-", "@", "\t", "\r"):
        return f"'{text}"
    return text


@router.get("/api/admin/submissions")
async def admin_list_submissions(
    response: Response,
    submission_type: str = Query("all", alias="type"),
    status: Optional[str] = Query(None),
    category: Optional[str] = Query(None),
    search: Optional[str] = Query(None),
    date_from: Optional[str] = Query(None),
    date_to: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
    _admin: str = Depends(_require_admin_auth),
) -> Dict[str, Any]:
    """Protected endpoint returning issues, feature suggestions, and feedback."""
    response.headers["Cache-Control"] = "no-store"
    try:
        return await feedback_store.list_submissions(
            submission_type=submission_type,
            status=status,
            category=category,
            search=search,
            date_from=date_from,
            date_to=date_to,
            limit=limit,
            offset=offset,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except FeedbackStorageError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@router.patch("/api/admin/issues/{item_id}")
async def admin_update_issue_status(
    item_id: int,
    body: StatusUpdateRequest,
    response: Response,
    _admin: str = Depends(_require_admin_auth),
) -> Dict[str, Any]:
    """Update status of an Issue Report (Pending, In Progress, Resolved, Rejected)."""
    response.headers["Cache-Control"] = "no-store"
    try:
        updated = await feedback_store.update_submission_status(
            table_type="issues",
            item_id=item_id,
            new_status=body.status,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except FeedbackStorageError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    return {"status": "ok", "record": updated}


@router.patch("/api/admin/suggestions/{item_id}")
async def admin_update_suggestion_status(
    item_id: int,
    body: StatusUpdateRequest,
    response: Response,
    _admin: str = Depends(_require_admin_auth),
) -> Dict[str, Any]:
    """Update status of a Feature Suggestion."""
    response.headers["Cache-Control"] = "no-store"
    try:
        updated = await feedback_store.update_submission_status(
            table_type="suggestions",
            item_id=item_id,
            new_status=body.status,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except FeedbackStorageError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    return {"status": "ok", "record": updated}


@router.get("/api/admin/export.csv")
async def admin_export_csv(
    submission_type: str = Query("all", alias="type"),
    status: Optional[str] = Query(None),
    category: Optional[str] = Query(None),
    search: Optional[str] = Query(None),
    date_from: Optional[str] = Query(None),
    date_to: Optional[str] = Query(None),
    _admin: str = Depends(_require_admin_auth),
) -> StreamingResponse:
    """Export filtered submissions as an RFC 4180 CSV download."""
    try:
        data = await feedback_store.list_submissions(
            submission_type=submission_type,
            status=status,
            category=category,
            search=search,
            date_from=date_from,
            date_to=date_to,
            limit=500,
            offset=0,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except FeedbackStorageError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(
        [
            "type",
            "id",
            "user_id",
            "category_or_title",
            "rating",
            "message_or_description",
            "contact",
            "status",
            "created_at",
            "updated_at",
        ]
    )
    for row in data["items"]:
        writer.writerow(
            [
                _csv_safe_cell(row.get("type")),
                _csv_safe_cell(row.get("id")),
                _csv_safe_cell(row.get("user_id")),
                _csv_safe_cell(row.get("category") or row.get("title") or ""),
                _csv_safe_cell(row.get("rating") or ""),
                _csv_safe_cell(row.get("description") or row.get("message") or ""),
                _csv_safe_cell(row.get("contact") or ""),
                _csv_safe_cell(row.get("status") or ""),
                _csv_safe_cell(row.get("created_at") or ""),
                _csv_safe_cell(row.get("updated_at") or ""),
            ]
        )

    csv_bytes = buf.getvalue().encode("utf-8")
    return StreamingResponse(
        iter([csv_bytes]),
        media_type="text/csv; charset=utf-8",
        headers={
            "Content-Disposition": 'attachment; filename="findmytrain_submissions.csv"',
            "Cache-Control": "no-store",
        },
    )


_ADMIN_HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>Find My Train — Admin Submissions</title>
<style>
  body { font-family: system-ui, -apple-system, sans-serif; margin: 0; background: #f4f6fa; color: #1a1f29; }
  header { background: #155799; color: #fff; padding: 16px 24px; display: flex; justify-content: space-between; align-items: center; }
  main { max-width: 1120px; margin: 20px auto; padding: 0 16px; }
  .card { background: #fff; border-radius: 10px; padding: 16px; box-shadow: 0 1px 4px rgba(0,0,0,.08); margin-bottom: 16px; }
  .row { display: flex; flex-wrap: wrap; gap: 10px; align-items: center; }
  input, select, button { padding: 8px 12px; border: 1px solid #cbd5e1; border-radius: 6px; font-size: 14px; }
  button { background: #155799; color: #fff; border: none; cursor: pointer; font-weight: 600; }
  button.secondary { background: #475569; }
  table { width: 100%; border-collapse: collapse; font-size: 14px; }
  th, td { text-align: left; padding: 10px 8px; border-bottom: 1px solid #e2e8f0; vertical-align: top; }
  th { background: #f8fafc; font-weight: 600; }
  .badge { display: inline-block; padding: 2px 8px; border-radius: 12px; font-size: 12px; font-weight: 600; background: #e2e8f0; }
  .msg { max-width: 360px; white-space: pre-wrap; word-break: break-word; }
</style>
</head>
<body>
<header>
  <strong>Find My Train — Admin Dashboard</strong>
  <span id="counts"></span>
</header>
<main>
  <div class="card row">
    <input id="adminKey" type="password" placeholder="Enter Admin API Key" style="min-width:240px" />
    <select id="typeFilter">
      <option value="all">All Types</option>
      <option value="issues">Issue Reports</option>
      <option value="suggestions">Feature Suggestions</option>
      <option value="feedback">Feedback & Ratings</option>
    </select>
    <input id="statusFilter" placeholder="Filter status (e.g. Pending)" />
    <input id="searchBox" placeholder="Search text/contact..." />
    <button onclick="loadData()">Load</button>
    <button class="secondary" onclick="exportCsv()">Export CSV</button>
  </div>
  <div class="card" id="errorBox" style="display:none;color:#b91c1c;"></div>
  <div class="card" style="overflow-x:auto;">
    <table>
      <thead>
        <tr>
          <th>Type</th><th>ID</th><th>Subject / Rating</th><th>Message</th><th>Contact</th><th>Status</th><th>Date</th>
        </tr>
      </thead>
      <tbody id="rows"></tbody>
    </table>
  </div>
</main>
<script>
const keyInput = document.getElementById('adminKey');
keyInput.value = sessionStorage.getItem('fmt_admin_key') || '';
function hdrs() {
  const k = keyInput.value.trim();
  sessionStorage.setItem('fmt_admin_key', k);
  return { 'X-Admin-Key': k, 'Content-Type': 'application/json' };
}
function qs() {
  const p = new URLSearchParams();
  p.set('type', document.getElementById('typeFilter').value);
  const st = document.getElementById('statusFilter').value.trim();
  const q = document.getElementById('searchBox').value.trim();
  if (st) p.set('status', st);
  if (q) p.set('search', q);
  return p.toString();
}
async function loadData() {
  const err = document.getElementById('errorBox');
  err.style.display = 'none';
  const r = await fetch('/api/admin/submissions?' + qs(), { headers: hdrs() });
  if (!r.ok) {
    const j = await r.json().catch(() => ({}));
    err.textContent = (r.status + ': ' + (j.detail || r.statusText));
    err.style.display = 'block';
    return;
  }
  const d = await r.json();
  document.getElementById('counts').textContent =
    `Issues: ${d.counts.issues} | Suggestions: ${d.counts.suggestions} | Feedback: ${d.counts.feedback}`;
  const tbody = document.getElementById('rows');
  tbody.innerHTML = '';
  for (const item of d.items) {
    const tr = document.createElement('tr');
    const subject = item.type === 'feedback' ? ('★'.repeat(item.rating || 0) + ' (' + item.rating + '/5)') : (item.category || item.title || '');
    const msg = item.description || item.message || '';
    const statuses = item.type === 'issues' ? ['Pending','In Progress','Resolved','Rejected'] : (item.type === 'suggestions' ? ['Pending','Under Review','Planned','Implemented','Rejected'] : []);
    let statusHtml = item.status ? `<span class="badge">${item.status}</span>` : '-';
    if (statuses.length) {
      statusHtml = `<select onchange="upd('${item.type}', ${item.id}, this.value)">` +
        statuses.map(s => `<option value="${s}" ${s===item.status?'selected':''}>${s}</option>`).join('') + `</select>`;
    }
    tr.innerHTML = `<td>${item.type}</td><td>${item.id}</td><td></td><td class="msg"></td><td></td><td>${statusHtml}</td><td>${(item.created_at||'').slice(0,19)}</td>`;
    tr.children[2].textContent = subject;
    tr.children[3].textContent = msg;
    tr.children[4].textContent = item.contact || item.user_id || '-';
    tbody.appendChild(tr);
  }
}
async function upd(type, id, status) {
  await fetch(`/api/admin/${type}/${id}`, { method: 'PATCH', headers: hdrs(), body: JSON.stringify({ status }) });
}
async function exportCsv() {
  const r = await fetch('/api/admin/export.csv?' + qs(), { headers: hdrs() });
  if (!r.ok) return loadData();
  const blob = await r.blob();
  const a = document.createElement('a');
  a.href = URL.createObjectURL(blob);
  a.download = 'findmytrain_submissions.csv';
  a.click();
}
</script>
</body>
</html>"""


@router.get("/admin", response_class=HTMLResponse)
async def admin_dashboard() -> HTMLResponse:
    """Serve the protected owner Admin Dashboard UI."""
    return HTMLResponse(_ADMIN_HTML, headers={"Cache-Control": "no-store"})
