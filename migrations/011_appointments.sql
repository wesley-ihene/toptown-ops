CREATE TABLE IF NOT EXISTS appointment_post (
  post TEXT PRIMARY KEY,
  label TEXT NOT NULL,
  prints_on_board INTEGER NOT NULL DEFAULT 0,
  assessable INTEGER NOT NULL DEFAULT 0,
  active INTEGER NOT NULL DEFAULT 1
);
INSERT OR IGNORE INTO appointment_post (post,label,prints_on_board,assessable) VALUES
  ('supervisor','Supervisor',1,1),
  ('pricing_clerk','Pricing Clerk',1,0),
  ('rail_count_filer','Rail Count Filer',0,1);
CREATE TABLE IF NOT EXISTS appointment (
  appointment_id TEXT PRIMARY KEY,
  branch TEXT NOT NULL,
  post TEXT NOT NULL REFERENCES appointment_post(post),
  staff_id TEXT,
  holder_name TEXT NOT NULL,
  basis TEXT NOT NULL,
  start_date TEXT NOT NULL,
  end_date TEXT NOT NULL,
  appointed_by TEXT NOT NULL,
  decision_note TEXT,
  closed_early_on TEXT,
  closed_reason TEXT,
  created_at TEXT NOT NULL DEFAULT (datetime('now')),
  CHECK (basis IN ('substantive','acting','cover','designated_deputy')),
  CHECK (date(start_date) IS NOT NULL AND date(end_date) IS NOT NULL AND end_date >= start_date),
  CHECK (length(trim(holder_name)) > 0),
  CHECK (length(trim(appointed_by)) > 0),
  CHECK (closed_early_on IS NULL OR length(trim(closed_reason)) > 0)
);
CREATE INDEX IF NOT EXISTS ix_appointment_lookup ON appointment(branch,post,start_date,end_date);
CREATE TRIGGER IF NOT EXISTS trg_appointment_no_overlap BEFORE INSERT ON appointment
FOR EACH ROW WHEN NEW.basis IN ('substantive','acting') BEGIN
 SELECT RAISE(ABORT,'overlapping appointment: one post-holder per shop') WHERE EXISTS (
  SELECT 1 FROM appointment a WHERE a.branch=NEW.branch AND a.post=NEW.post
   AND a.basis IN ('substantive','acting')
   AND NEW.start_date <= a.end_date AND a.start_date <= NEW.end_date
 );
END;
CREATE TRIGGER IF NOT EXISTS trg_appointment_immutable BEFORE UPDATE ON appointment
FOR EACH ROW WHEN NEW.branch <> OLD.branch OR NEW.post <> OLD.post
 OR NEW.holder_name <> OLD.holder_name OR NEW.basis <> OLD.basis
 OR NEW.start_date <> OLD.start_date OR NEW.appointed_by <> OLD.appointed_by
 OR NEW.end_date > OLD.end_date OR NEW.staff_id IS NOT OLD.staff_id
 OR NEW.decision_note IS NOT OLD.decision_note OR NEW.created_at <> OLD.created_at
BEGIN
 SELECT RAISE(ABORT,'appointments are append-only; close this one and appoint again');
END;
