-- Removal-only events can be filed after a count without rewriting that count.
CREATE TABLE IF NOT EXISTS rail_oldest_removal (
    removal_id TEXT PRIMARY KEY,
    branch TEXT NOT NULL,
    rail_code TEXT NOT NULL,
    line_code TEXT NOT NULL,
    removal_date TEXT NOT NULL,
    oldest_tag_week TEXT NOT NULL,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    reason TEXT NOT NULL CHECK (reason IN ('change_tag', 'clearance', 'rag')),
    submitted_by TEXT NOT NULL,
    on_behalf_of TEXT,
    created_at TEXT NOT NULL,
    FOREIGN KEY (branch, rail_code, line_code)
        REFERENCES rail_register (branch, rail_code, line_code)
);
CREATE INDEX IF NOT EXISTS ix_rail_oldest_removal_week
    ON rail_oldest_removal (branch, removal_date, rail_code, line_code);
