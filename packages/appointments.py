"""File-backed appointment contract shared by Capture and read-only displays."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import json
import logging
from pathlib import Path
from typing import Any, Mapping
from uuid import uuid4

LOGGER = logging.getLogger(__name__)


def week_for(on_date: str | date) -> tuple[str, str]:
    day = date.fromisoformat(on_date) if isinstance(on_date, str) else on_date
    start = day - timedelta(days=(day.weekday() - 5) % 7)
    return start.isoformat(), (start + timedelta(days=6)).isoformat()


def load_register(root: str | Path) -> dict[str, Any]:
    path = Path(root) / "analytics" / "appointments" / "register.json"
    durable_path = Path(root) / "records" / "structured" / "appointments" / "register.json"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        if durable_path.exists():
            raise FileNotFoundError(f"Appointment analytics export missing while durable export exists: {path}")
        return {"posts": [], "appointments": [], "exported": 0, "missing": True}
    if not isinstance(payload, dict) or not isinstance(payload.get("appointments"), list):
        raise ValueError(f"Invalid appointment register: {path}")
    durable = json.loads(durable_path.read_text(encoding="utf-8"))
    if not isinstance(durable, dict) or not payload.get("generated_at") or payload["generated_at"] != durable.get("generated_at"):
        raise ValueError(f"Appointment exports disagree: {path} and {durable_path}")
    return payload


def resolve(register: Mapping[str, Any], branch: str, post: str, on_date: str) -> dict[str, Any]:
    date.fromisoformat(on_date)
    rows = [row for row in register.get("appointments", [])
            if row["branch"] == branch and row["post"] == post]
    holders = [row for row in rows if row["basis"] in ("substantive", "acting")]
    matching = [row for row in holders if row["start_date"] <= on_date <= row["end_date"]]
    covers = [row for row in rows if row["basis"] == "cover"
              and row["start_date"] <= on_date <= row["end_date"]]
    if len(matching) > 1:
        return {"state": "conflicting", "label": "conflicting", "cover": covers}
    if matching:
        row = matching[0]
        label = row["holder_name"] + (" (Acting)" if row["basis"] == "acting" else "")
        if covers:
            label += " · cover: " + ", ".join(f"{c['holder_name']} to {c['end_date']}" for c in covers)
        return {"state": "confirmed", "label": label, "appointment": row, "cover": covers}
    prior = sorted((row for row in holders if row["end_date"] < on_date),
                   key=lambda row: row["end_date"], reverse=True)
    if prior:
        row = prior[0]
        return {"state": "unconfirmed",
                "label": f"{row['holder_name']} — last confirmed week ending {row['end_date']}; this week unconfirmed",
                "appointment": row, "cover": covers}
    return {"state": "unnamed", "label": "unnamed", "cover": covers}


def export_register(connection: Any, root: str | Path, on_date: str | None = None) -> bool:
    """Replace each register view separately; report a failed export to the caller."""
    today = on_date or date.today().isoformat()
    start, end = week_for(today)
    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "week": {"start": start, "end": end},
        "posts": [dict(row) for row in connection.execute(
            "SELECT post,label,prints_on_board,assessable,active FROM appointment_post ORDER BY post")],
        "appointments": [dict(row) for row in connection.execute(
            "SELECT appointment_id,branch,post,holder_name,basis,start_date,end_date,"
            "appointed_by,decision_note,closed_early_on FROM appointment ORDER BY branch,post,start_date")],
        "exported": 1,
    }
    paths = [Path(root) / "analytics" / "appointments" / "register.json",
             Path(root) / "records" / "structured" / "appointments" / "register.json"]
    try:
        for path in paths:
            path.parent.mkdir(parents=True, exist_ok=True)
            staging = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
            try:
                staging.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
                staging.replace(path)
            finally:
                staging.unlink(missing_ok=True)
    except OSError:
        LOGGER.exception("Appointment register export failed")
        return False
    return True
