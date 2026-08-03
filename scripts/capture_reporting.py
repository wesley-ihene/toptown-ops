"""Shared read-only access helpers for capture reporting scripts."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date
import os
from pathlib import Path
import sqlite3
from typing import Iterator, Sequence

from apps.data_capture.master_data import MasterData
from packages.branch_registry import active_branch_slugs
from packages.common.paths import REPO_ROOT


class ReportingError(RuntimeError):
    """The capture reporting source could not be read safely."""


def capture_database_path(repo_root: str | Path = REPO_ROOT) -> Path:
    """Return the capture DB path using the capture app's environment contract."""

    configured = os.environ.get("TOPTOWN_CAPTURE_DB")
    return Path(configured) if configured else Path(repo_root) / "data" / "capture.sqlite3"


def configured_branches(
    repo_root: str | Path = REPO_ROOT,
    *,
    active_on: date | None = None,
) -> list[str]:
    """Load all configured branches, or only those active on one date."""

    branches = MasterData(root=Path(repo_root)).branches()
    if not branches:
        raise ReportingError("No canonical branches are configured in config/branches.yaml.")
    if len(branches) != len(set(branches)):
        raise ReportingError("config/branches.yaml contains duplicate branch slugs.")
    if active_on is not None:
        try:
            active = set(active_branch_slugs(active_on, root=repo_root))
        except ValueError as error:
            raise ReportingError(str(error)) from error
        branches = [branch for branch in branches if branch in active]
    return branches


@contextmanager
def readonly_capture_connection(
    database: str | Path,
    *,
    required_tables: Sequence[str] = ("reports",),
) -> Iterator[sqlite3.Connection]:
    """Open the capture DB in enforced SQLite read-only mode."""

    path = Path(database)
    if not path.is_file():
        raise ReportingError(f"Capture database not found: {path}")
    connection: sqlite3.Connection | None = None
    try:
        connection = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=10)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA query_only = ON")
        tables = {
            str(row[0])
            for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        missing = [table for table in required_tables if table not in tables]
        if missing:
            raise ReportingError(
                "Capture database is missing required table(s): " + ", ".join(missing) + "."
            )
        yield connection
    except sqlite3.Error as exc:
        raise ReportingError(f"Could not read capture database {path}: {exc}") from exc
    finally:
        if connection is not None:
            connection.close()
