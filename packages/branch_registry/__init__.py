"""Canonical branch metadata and deterministic intake aliases."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import yaml

from packages.common.paths import REPO_ROOT
from packages.normalization.branches import (
    BRANCH_ALIASES,
    CANONICAL_BRANCHES,
    BranchMatch,
    canonical_branch_slug,
    canonical_branch_slug_or_none,
    configured_branch_slugs,
    is_canonical_branch_slug,
    normalize_branch_text,
    resolve_branch_alias,
)


@dataclass(frozen=True, slots=True)
class BranchRecord:
    """One configured branch and its expectation start date."""

    slug: str
    display_name: str
    town: str | None = None
    channel_label: str | None = None
    active_from: date | None = None
    activation_pending: bool = False

    def is_active_on(self, report_date: date) -> bool:
        """Return whether reports are expected from this branch on a date."""

        if self.activation_pending:
            return False
        return self.active_from is None or report_date >= self.active_from


def configured_branch_records(root: str | Path = REPO_ROOT) -> tuple[BranchRecord, ...]:
    """Load ordered branch records, falling back to built-in canonicals."""

    path = Path(root) / "config" / "branches.yaml"
    try:
        payload = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except FileNotFoundError:
        return tuple(
            BranchRecord(slug=slug, display_name=display_name)
            for slug, display_name in CANONICAL_BRANCHES.items()
        )
    rows = payload.get("branches") if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        raise ValueError(f"{path} must contain a branches list")

    records: list[BranchRecord] = []
    seen: set[str] = set()
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError(f"branch entries in {path} must be mappings")
        slug = str(row.get("slug") or "").strip()
        if slug not in CANONICAL_BRANCHES:
            raise ValueError(f"unknown canonical branch in {path}: {slug!r}")
        if slug in seen:
            raise ValueError(f"duplicate branch in {path}: {slug}")
        seen.add(slug)
        records.append(_branch_record(row, slug=slug, path=path))
    if not records:
        raise ValueError(f"{path} must configure at least one branch")
    return tuple(records)


def active_branch_records(
    report_date: date,
    *,
    root: str | Path = REPO_ROOT,
) -> tuple[BranchRecord, ...]:
    """Return registry entries expected to report on ``report_date``."""

    return tuple(
        record
        for record in configured_branch_records(root)
        if record.is_active_on(report_date)
    )


def active_branch_slugs(
    report_date: date,
    *,
    root: str | Path = REPO_ROOT,
) -> tuple[str, ...]:
    """Return ordered canonical slugs expected to report on a date."""

    return tuple(record.slug for record in active_branch_records(report_date, root=root))


def _branch_record(row: dict[str, Any], *, slug: str, path: Path) -> BranchRecord:
    raw_active_from = row.get("active_from")
    activation_pending = "active_from" in row and raw_active_from is None
    active_from = None
    if raw_active_from is not None:
        if not isinstance(raw_active_from, (str, date)):
            raise ValueError(f"active_from for {slug} in {path} must use YYYY-MM-DD")
        try:
            active_from = (
                raw_active_from
                if isinstance(raw_active_from, date)
                else date.fromisoformat(raw_active_from.strip())
            )
        except ValueError as error:
            raise ValueError(
                f"active_from for {slug} in {path} must use YYYY-MM-DD"
            ) from error
    display_name = str(row.get("name") or CANONICAL_BRANCHES[slug]).strip()
    town = str(row.get("town") or "").strip() or None
    channel_label = str(row.get("channel_label") or "").strip() or None
    return BranchRecord(
        slug=slug,
        display_name=display_name,
        town=town,
        channel_label=channel_label,
        active_from=active_from,
        activation_pending=activation_pending,
    )

__all__ = [
    "BRANCH_ALIASES",
    "CANONICAL_BRANCHES",
    "BranchRecord",
    "BranchMatch",
    "active_branch_records",
    "active_branch_slugs",
    "canonical_branch_slug",
    "canonical_branch_slug_or_none",
    "configured_branch_records",
    "configured_branch_slugs",
    "is_canonical_branch_slug",
    "normalize_branch_text",
    "resolve_branch_alias",
]
