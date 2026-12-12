"""Appointment history, weekly confirmation, and file-backed resolution."""

from __future__ import annotations

from pathlib import Path
import json
import re
import sqlite3

import pytest

from apps.data_capture.app import create_app
from apps.data_capture.db import CaptureStore
from packages.appointments import load_register, resolve
from scripts.seed_appointments_2026_11_24 import seed

ROOT = Path(__file__).resolve().parents[1]


def test_seed_and_date_resolver_preserve_handover_and_cover(tmp_path: Path) -> None:
    assert seed(tmp_path / "db.sqlite3", tmp_path) == (12, True)
    assert seed(tmp_path / "db.sqlite3", tmp_path) == (0, True)
    register = load_register(tmp_path)
    assert resolve(register, "lae_malaita", "supervisor", "2026-11-18")["state"] == "unnamed"
    assert resolve(register, "lae_malaita", "supervisor", "2026-11-19")["label"] == "Anita Tangoi (Acting)"
    assert "Liab Yawano" in resolve(register, "lae_malaita", "supervisor", "2026-11-24")["label"]
    assert "Kerri Iki" in resolve(register, "lae_malaita", "supervisor", "2026-11-26")["label"]
    assert "cover:" not in resolve(register, "lae_malaita", "supervisor", "2026-11-27")["label"]
    assert resolve(register, "lae_malaita", "supervisor", "2026-11-28")["state"] == "unconfirmed"
    assert resolve(register, "waigani", "supervisor", "2026-11-24")["state"] == "unnamed"
    assert register["posts"][0]["post"] == "pricing_clerk"
    assert next(post for post in register["posts"] if post["post"] == "pricing_clerk")["assessable"] == 0


def test_register_reader_rejects_divergent_exports(tmp_path: Path) -> None:
    seed(tmp_path / "db.sqlite3", tmp_path)
    durable = tmp_path / "records" / "structured" / "appointments" / "register.json"
    payload = json.loads(durable.read_text(encoding="utf-8"))
    payload["generated_at"] = "2000-01-01T00:00:00+00:00"
    durable.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ValueError, match="Appointment exports disagree"):
        load_register(tmp_path)


def test_overlap_and_immutable_terms_are_enforced_by_database(tmp_path: Path) -> None:
    db = tmp_path / "db.sqlite3"
    seed(db, tmp_path)
    store = CaptureStore(db)
    with pytest.raises(sqlite3.IntegrityError, match="overlapping appointment"):
        with store.transaction() as connection:
            connection.execute(
                "INSERT INTO appointment (appointment_id,branch,post,holder_name,basis,start_date,end_date,appointed_by)"
                " VALUES ('overlap','lae_malaita','supervisor','Other','acting','2026-11-24','2026-11-27','Manager')")
    with pytest.raises(sqlite3.IntegrityError, match="append-only"):
        with store.transaction() as connection:
            connection.execute(
                "UPDATE appointment SET end_date='2026-12-04' WHERE branch='lae_malaita'"
                " AND post='supervisor' AND start_date='2026-11-21' AND basis='acting'")


def test_admin_can_confirm_week_and_export_without_changing_filing_roles(tmp_path: Path) -> None:
    (tmp_path / "config").mkdir()
    for name in ("leave.yaml", "branches.yaml"):
        (tmp_path / "config" / name).write_bytes((ROOT / "config" / name).read_bytes())
    db = tmp_path / "db.sqlite3"
    app = create_app({"TESTING": True, "DATABASE": str(db), "REPO_ROOT": str(tmp_path),
                      "SESSION_COOKIE_SECURE": False})
    store = CaptureStore(db)
    admin_id = store.create_user(full_name="Test Manager", username="manager",
                                 password="long-test-password", role="admin", branch=None,
                                 actor_user_id=None)
    with store.transaction() as connection:
        connection.execute("UPDATE users SET must_change_password=0 WHERE user_id=?", (admin_id,))
    client = app.test_client()
    assert client.get("/admin/appointments").status_code == 302
    login_page = client.get("/login").get_data(as_text=True)
    csrf = re.search(r'name="_csrf" value="([^"]+)"', login_page).group(1)
    assert client.post("/login", data={"_csrf": csrf, "username": "manager",
                                       "password": "long-test-password"}).status_code == 302
    html = client.get("/admin/appointments").get_data(as_text=True)
    csrf = re.search(r'name="_csrf" value="([^"]+)"', html).group(1)
    response = client.post("/admin/appointments", data={
        "_csrf": csrf, "action": "confirm_week", "branch": "waigani",
        "week_start": "2026-11-21", "supervisor_name": "Francis Ano",
        "supervisor_basis": "substantive", "pricing_clerk_name": "Moviyo Alex",
        "pricing_clerk_basis": "substantive"})
    assert response.status_code == 302
    register = load_register(tmp_path)
    assert resolve(register, "waigani", "supervisor", "2026-11-24")["label"] == "Francis Ano"
    page = client.get("/admin/appointments")
    assert page.status_code == 200
    assert b"Term evidence" in page.data
    assert b"not assessable" in page.data
    supervisor = next(row for row in register["appointments"] if row["post"] == "supervisor")
    assessment = client.get(f"/admin/appointments/{supervisor['appointment_id']}/assessment")
    assert assessment.status_code == 200
    assert b"Returns filed / due" in assessment.data
    clerk = next(row for row in register["appointments"] if row["post"] == "pricing_clerk")
    assert client.get(f"/admin/appointments/{clerk['appointment_id']}/assessment").status_code == 404
    with store.connect() as connection:
        assert connection.execute("SELECT role FROM users WHERE user_id=?", (admin_id,)).fetchone()[0] == "admin"
