-- Best Seller Points: optional override of the oldest tag reviewed per week.
-- With no row, the review week is the calendar week 28 days before week_start.
CREATE TABLE IF NOT EXISTS points_review_week (
    branch            TEXT NOT NULL,
    week_start        TEXT NOT NULL,
    review_week_start TEXT NOT NULL REFERENCES tag_week_calendar(week_start),
    set_by            TEXT,
    created_at        TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (branch, week_start)
);
