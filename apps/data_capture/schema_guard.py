"""Compare the users table definitions without changing a database."""

from __future__ import annotations

import re

from .db import SCHEMA


def users_schema() -> str:
    match = re.search(r"CREATE TABLE IF NOT EXISTS users\s*\(.*?\n\);", SCHEMA, re.S)
    if match is None:
        raise ValueError("users CREATE TABLE is missing from SCHEMA")
    return match.group(0)


def normalized_users_schema(sql: str) -> str:
    sql = re.sub(r'^CREATE TABLE (?:IF NOT EXISTS )?"?users"?', "CREATE TABLE users", sql.strip())
    return " ".join(sql.rstrip(";").split())
