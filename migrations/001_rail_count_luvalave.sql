-- Rail Count pilot, Luvalave. ADDITIVE ONLY.
-- No existing table is altered. Reverse by dropping these four tables.

-- 1. The clock. Colour is a label; the WEEK is the key.
CREATE TABLE IF NOT EXISTS tag_week_calendar (
    week_start TEXT PRIMARY KEY,
    week_end   TEXT NOT NULL,
    colour     TEXT NOT NULL,
    active     INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

-- 2. The line register. Data, not config.
CREATE TABLE IF NOT EXISTS rail_register (
    branch         TEXT NOT NULL,
    rail_code      TEXT NOT NULL,
    rail_label     TEXT NOT NULL,
    line_code      TEXT NOT NULL,
    line_label     TEXT NOT NULL,
    owner_staff_id TEXT,
    cover_staff_id TEXT,
    active         INTEGER NOT NULL DEFAULT 1,
    as_found_date  TEXT,
    created_at     TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (branch, rail_code, line_code)
);

-- 3. Aliases. Resolve what the floor writes to one key, never guess.
--    Keyed on branch+alias so an ambiguous word cannot be an alias twice.
CREATE TABLE IF NOT EXISTS rail_line_alias (
    branch     TEXT NOT NULL,
    alias_text TEXT NOT NULL,
    rail_code  TEXT NOT NULL,
    line_code  TEXT NOT NULL,
    added_by   TEXT,
    added_at   TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (branch, alias_text)
);

-- 4. The count. Append-only; a correction is a new version.
CREATE TABLE IF NOT EXISTS rail_count (
    count_id            TEXT PRIMARY KEY,
    branch              TEXT NOT NULL,
    rail_code           TEXT NOT NULL,
    line_code           TEXT,
    line_text_raw       TEXT NOT NULL,
    count_date          TEXT NOT NULL,
    count_time          TEXT,
    pieces              INTEGER NOT NULL CHECK (pieces >= 0),
    display             INTEGER NOT NULL DEFAULT 0 CHECK (display >= 0),
    oldest_tag_week     TEXT REFERENCES tag_week_calendar(week_start),
    oldest_tag_unknown  INTEGER NOT NULL DEFAULT 0,
    oldest_qty          INTEGER NOT NULL DEFAULT 0 CHECK (oldest_qty >= 0),
    note_verbatim       TEXT,
    submitted_by        TEXT NOT NULL,
    counted_by_staff_id TEXT,
    on_behalf_of        TEXT,
    unresolved_line     INTEGER NOT NULL DEFAULT 0,
    version             INTEGER NOT NULL DEFAULT 1 CHECK (version >= 1),
    supersedes_count_id TEXT REFERENCES rail_count(count_id),
    change_reason       TEXT,
    created_at          TEXT NOT NULL DEFAULT (datetime('now')),
    CHECK (display <= pieces),
    CHECK (oldest_qty <= pieces),
    CHECK ((oldest_tag_week IS NOT NULL) OR (oldest_tag_unknown = 1)),
    CHECK ((version = 1 AND supersedes_count_id IS NULL AND change_reason IS NULL)
        OR (version > 1 AND supersedes_count_id IS NOT NULL
            AND length(trim(change_reason)) > 0))
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_rail_count_line_day
    ON rail_count (branch, rail_code,
                   COALESCE(line_code, 'raw:' || line_text_raw),
                   count_date, version);
CREATE INDEX IF NOT EXISTS ix_rail_count_day
    ON rail_count (branch, count_date);
CREATE INDEX IF NOT EXISTS ix_rail_count_series
    ON rail_count (branch, rail_code, line_code, count_date);

-- The colour calendar, seeded ONLY from the 26 September memo.
-- Weeks before 26/09 are deliberately absent: anything older is
-- recorded as "older / unknown week" rather than guessed.
INSERT OR IGNORE INTO tag_week_calendar (week_start, week_end, colour) VALUES
    ('2026-09-26','2026-10-02','Orange'),
    ('2026-10-03','2026-10-09','Blue'),
    ('2026-10-10','2026-10-16','Green'),
    ('2026-10-17','2026-10-23','Red'),
    ('2026-10-24','2026-10-30','Milky White');
