CREATE TABLE "users" (
    user_id TEXT PRIMARY KEY,
    full_name TEXT NOT NULL,
    username TEXT NOT NULL UNIQUE COLLATE NOCASE,
    password_hash TEXT NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('supervisor','acting_supervisor','pricing_clerk','data_entry','admin')),
    branch TEXT,
    is_active INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0,1)),
    created_at TEXT NOT NULL,
    deactivated_at TEXT, must_change_password INTEGER NOT NULL DEFAULT 0,
    CHECK ((role = 'admin' AND branch IS NULL) OR (role <> 'admin' AND branch IS NOT NULL))
)
