"""Read-only guard for the deployed users table. Pass the database path."""

from __future__ import annotations

import argparse
from pathlib import Path
import sqlite3
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from apps.data_capture.schema_guard import normalized_users_schema, users_schema


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    args = parser.parse_args()
    try:
        connection = sqlite3.connect(args.database.resolve().as_uri() + "?mode=ro", uri=True)
        try:
            row = connection.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='users'").fetchone()
        finally:
            connection.close()
    except sqlite3.Error as exc:
        print(f"Could not read users schema: {exc}", file=sys.stderr)
        return 2
    if row is None or normalized_users_schema(users_schema()) != normalized_users_schema(row[0]):
        print("users schema differs from db.py SCHEMA", file=sys.stderr)
        return 1
    print("users schema matches db.py SCHEMA")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
