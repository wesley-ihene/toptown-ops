"""Fail-closed adapters for branch roster, section, and product master data."""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
import re
import sqlite3
from typing import Any

import yaml

from packages.common.paths import REPO_ROOT


SERVICE_SECTION_BRANCHES = (
    "waigani",
    "bena_road",
    "lae_malaita",
    "lae_5th_street",
    "luvalave",
)
STAFF_PERFORMANCE_SECTIONS = (
    {"canonical": "mens", "label": "Men's", "section_type": "product"},
    {"canonical": "ladies", "label": "Ladies'", "section_type": "product"},
    {"canonical": "kids", "label": "Kids'", "section_type": "product"},
    {"canonical": "shoes", "label": "Shoe", "section_type": "product"},
    {"canonical": "beddings", "label": "Beddings", "section_type": "product"},
    {
        "canonical": "door",
        "label": "Door",
        "section_type": "service",
    },
    {
        "canonical": "pricing_room",
        "label": "Pricing Room",
        "section_type": "service",
    },
    {
        "canonical": "till",
        "label": "Till/Cashier",
        "section_type": "service",
    },
    {
        "canonical": "supervision",
        "label": "Supervision",
        "section_type": "service",
    },
)


@dataclass(frozen=True, slots=True)
class MasterData:
    """Read-only master-data view used by entry validation."""

    root: Path = REPO_ROOT
    database: Path | None = None

    def branches(self) -> list[str]:
        payload = self._yaml(self.root / "config" / "branches.yaml")
        rows = payload.get("branches", []) if isinstance(payload, dict) else []
        return [str(row.get("slug", "")).strip() for row in rows if isinstance(row, dict) and row.get("slug")]

    def staff(self, branch: str) -> list[str]:
        """Read the active DB roster, falling back only before the first import."""

        database_names = self._database_staff(branch)
        if database_names is not None:
            return database_names
        return self._markdown_staff().get(branch, [])

    def staff_seed(self) -> list[tuple[str, str]]:
        """Return active markdown rows for the explicit one-time importer."""

        return [
            (branch, name)
            for branch, names in self._markdown_staff().items()
            for name in names
        ]

    def _database_staff(self, branch: str) -> list[str] | None:
        if self.database is None or not self.database.exists():
            return None
        try:
            uri = f"file:{self.database.resolve()}?mode=ro"
            with sqlite3.connect(uri, uri=True) as connection:
                table = connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='staff'"
                ).fetchone()
                if table is None:
                    return None
                if connection.execute("SELECT COUNT(*) FROM staff").fetchone()[0] == 0:
                    return None
                rows = connection.execute(
                    "SELECT full_name FROM staff WHERE branch=? AND is_active=1 "
                    "ORDER BY full_name COLLATE NOCASE",
                    (branch,),
                )
                return [str(row[0]) for row in rows]
        except sqlite3.Error:
            # Once a populated DB exists, fail closed instead of silently using a stale file.
            return []

    def _markdown_staff(self) -> dict[str, list[str]]:
        """Parse active names from STAFF/master_staff_list.md branch tables.

        Expected headings are ``## <branch slug>``. The first table column is
        the staff name; an optional Active column accepts yes/true/active/1.
        """

        path = self.root / "STAFF" / "master_staff_list.md"
        if not path.exists():
            return {}
        current: str | None = None
        headers: list[str] = []
        result: dict[str, list[str]] = {}
        for raw_line in path.read_text(encoding="utf-8").splitlines():
            heading = re.match(r"^##\s+(.+?)\s*$", raw_line)
            if heading:
                current = _slug(heading.group(1))
                headers = []
                continue
            if current is None or not raw_line.strip().startswith("|"):
                continue
            cells = [cell.strip() for cell in raw_line.strip().strip("|").split("|")]
            if not cells or all(re.fullmatch(r":?-+:?", cell) for cell in cells):
                continue
            if not headers:
                headers = [cell.casefold() for cell in cells]
                continue
            record = dict(zip(headers, cells))
            name = record.get("staff name") or record.get("name") or cells[0]
            active = record.get("active", "yes").casefold()
            if name and active in {"yes", "true", "active", "1", "y"}:
                result.setdefault(current, []).append(name)
        return {branch: _unique(names) for branch, names in result.items()}

    def sections(self, branch: str) -> list[str]:
        payload = self._yaml(self.root / "config" / "sections" / f"{branch}.yaml")
        section_root = payload.get("sections", {}) if isinstance(payload, dict) else {}
        legacy = section_root.get("hr_performance_legacy", []) if isinstance(section_root, dict) else []
        return _unique(
            [choice["canonical"] for choice in self.section_choices(branch)]
            + [_section_canonical(row) for row in legacy]
        )

    def section_choices(self, branch: str) -> list[dict[str, str]]:
        """Return canonical values and display labels without weakening validation."""

        payload = self._yaml(self.root / "config" / "sections" / f"{branch}.yaml")
        section_root = payload.get("sections", {}) if isinstance(payload, dict) else {}
        rows = section_root.get("hr_performance", []) if isinstance(section_root, dict) else []
        choices: list[dict[str, str]] = []
        seen: set[str] = set()
        for row in rows:
            if isinstance(row, str):
                canonical = row.strip()
                label = canonical
            elif isinstance(row, dict):
                canonical = str(
                    row.get("canonical") or row.get("name") or row.get("slug") or ""
                ).strip()
                label = str(row.get("label") or canonical).strip()
            else:
                continue
            key = canonical.casefold()
            if canonical and key not in seen:
                seen.add(key)
                section_type = str(
                    row.get("section_type") if isinstance(row, dict) else ""
                ).strip()
                choices.append(
                    {
                        "canonical": canonical,
                        "label": label or canonical,
                        "section_type": section_type or (
                            "service"
                            if canonical in {"door", "pricing_room", "till", "supervision"}
                            else "product"
                        ),
                    }
                )
        return choices

    def products(self) -> list[str]:
        payload = self._yaml(self.root / "config" / "products.yaml")
        rows = payload.get("products", []) if isinstance(payload, dict) else []
        return _unique(
            str(row.get("name", "")) if isinstance(row, dict) else str(row)
            for row in rows
        )

    def readiness(self, branch: str) -> list[str]:
        problems = []
        if branch not in self.branches():
            problems.append("Branch is not present in config/branches.yaml.")
        if not self.staff(branch):
            problems.append("Active staff roster is empty; import or add staff before capture.")
        if not self.sections(branch):
            problems.append(f"Staff-performance sections are empty in config/sections/{branch}.yaml.")
        if not self.products():
            problems.append("Product master is empty or config/products.yaml is missing; bale items will be flagged unresolved.")
        return problems

    @staticmethod
    def _yaml(path: Path) -> Any:
        if not path.exists():
            return {}
        return yaml.safe_load(path.read_text(encoding="utf-8")) or {}


def _slug(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", value.casefold()).strip("_")


def _unique(values: Any) -> list[str]:
    seen: set[str] = set()
    result: list[str] = []
    for raw in values:
        value = str(raw).strip()
        if value and value.casefold() not in seen:
            seen.add(value.casefold())
            result.append(value)
    return result


def _section_canonical(row: Any) -> str:
    if isinstance(row, str):
        return row.strip()
    if isinstance(row, dict):
        return str(row.get("canonical") or row.get("name") or row.get("slug") or "").strip()
    return ""


def add_staff_performance_service_sections(
    root: Path = REPO_ROOT,
    branches: tuple[str, ...] = SERVICE_SECTION_BRANCHES,
) -> dict[str, int]:
    """Standardize visible sections and retain prior canonicals as legacy-only."""

    summary: dict[str, int] = {}
    for branch in branches:
        path = root / "config" / "sections" / f"{branch}.yaml"
        if not path.exists():
            raise FileNotFoundError(f"Missing section master: {path}")
        source = path.read_text(encoding="utf-8")
        payload = yaml.safe_load(source) or {}
        section_root = payload.get("sections", {}) if isinstance(payload, dict) else {}
        rows = section_root.get("hr_performance") if isinstance(section_root, dict) else None
        if not isinstance(rows, list):
            raise ValueError(f"sections.hr_performance must be a list in {path}")
        legacy_rows = section_root.get("hr_performance_legacy", [])
        if not isinstance(legacy_rows, list):
            raise ValueError(f"sections.hr_performance_legacy must be a list in {path}")
        standard = {section["canonical"].casefold() for section in STAFF_PERFORMANCE_SECTIONS}
        legacy = [
            canonical
            for canonical in _unique(
                [_section_canonical(row) for row in legacy_rows]
                + [
                    _section_canonical(row)
                    for row in rows
                    if _section_canonical(row).casefold() not in standard
                ]
            )
            if canonical.casefold() not in standard
        ]
        target_signature = [
            (section["canonical"], section["label"], section["section_type"])
            for section in STAFF_PERFORMANCE_SECTIONS
        ]
        current_signature = [
            (
                _section_canonical(row),
                str(row.get("label") or "") if isinstance(row, dict) else "",
                str(row.get("section_type") or "") if isinstance(row, dict) else "",
            )
            for row in rows
        ]
        existing_legacy = _unique(_section_canonical(row) for row in legacy_rows)
        changed = current_signature != target_signature or existing_legacy != legacy
        if changed:
            path.write_text(
                _replace_hr_performance_yaml(source, list(STAFF_PERFORMANCE_SECTIONS), legacy),
                encoding="utf-8",
            )
        summary[branch] = int(changed)
    return summary


def _replace_hr_performance_yaml(
    source: str,
    sections: list[dict[str, str]],
    legacy: list[str],
) -> str:
    """Replace only the performance section blocks, preserving unrelated YAML."""

    lines = source.splitlines(keepends=True)
    legacy_block = _yaml_block(lines, "hr_performance_legacy")
    if legacy_block is not None:
        del lines[legacy_block[0]:legacy_block[1]]
    current_block = _yaml_block(lines, "hr_performance")
    if current_block is None:
        raise ValueError("Missing sections.hr_performance YAML key")
    start, end, key_indent = current_block
    item_indent = key_indent + "  "
    replacement = [f"{key_indent}hr_performance:\n"]
    for section in sections:
        replacement.extend(
            (
                f"{item_indent}- canonical: {section['canonical']}\n",
                f"{item_indent}  label: {json.dumps(section['label'])}\n",
                f"{item_indent}  section_type: {section['section_type']}\n",
            )
        )
    if legacy:
        replacement.append(f"{key_indent}hr_performance_legacy:\n")
        replacement.extend(f"{item_indent}- {canonical}\n" for canonical in legacy)
    lines[start:end] = replacement
    return "".join(lines)


def _yaml_block(lines: list[str], key: str) -> tuple[int, int, str] | None:
    for start, line in enumerate(lines):
        match = re.match(rf"^(\s*){re.escape(key)}:\s*(.*?)\s*(?:\n)?$", line)
        if not match:
            continue
        key_indent = match.group(1)
        remainder = match.group(2)
        if remainder and remainder != "[]" and not remainder.startswith("#"):
            raise ValueError(f"sections.{key} must use a YAML block list")
        end = len(lines)
        for index in range(start + 1, len(lines)):
            if not lines[index].strip() or lines[index].lstrip().startswith("#"):
                continue
            indent = len(lines[index]) - len(lines[index].lstrip())
            if indent <= len(key_indent):
                end = index
                break
        return start, end, key_indent
    return None
