-- 007: allow the data_entry role in users.role. 19/11/2026 (Wesley Ihene).
--
-- SQLite cannot ALTER a CHECK constraint, so this REBUILDS the users table.
-- The ONLY intended change is the role list: 'data_entry' is added between
-- 'pricing_clerk' and 'admin', the order already used at db.py:175 and
-- rail_routes.py:27. Nothing else changes: not the branch CHECK, not the
-- column order, not must_change_password (which still has no IN (0,1)
-- CHECK on the live table; that is a separate migration).
--
-- BEFORE-STATE. Live DDL, verbatim, from
--   select sql from sqlite_master where name='users';
-- read on 19/11/2026 immediately before this file was written:
--
-- CREATE TABLE users (
--     user_id TEXT PRIMARY KEY,
--     full_name TEXT NOT NULL,
--     username TEXT NOT NULL UNIQUE COLLATE NOCASE,
--     password_hash TEXT NOT NULL,
--     role TEXT NOT NULL CHECK (role IN ('supervisor','acting_supervisor','pricing_clerk','admin')),
--     branch TEXT,
--     is_active INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0,1)),
--     created_at TEXT NOT NULL,
--     deactivated_at TEXT, must_change_password INTEGER NOT NULL DEFAULT 0,
--     CHECK ((role = 'admin' AND branch IS NULL) OR (role <> 'admin' AND branch IS NOT NULL))
-- )
--
-- plus one trigger, users_no_delete, and two automatic indexes
-- (sqlite_autoindex_users_1 and _2) that CREATE TABLE rebuilds from the
-- PRIMARY KEY and the inline UNIQUE COLLATE NOCASE.
--
-- HOW TO RUN (sqlite3 CLI; the dot-commands below are CLI commands):
--   sqlite3 -bail data/capture.sqlite3 < migrations/007_users_role_data_entry.sql
-- Take a .backup first and dry-run against a copy.
--
-- SAFETY
--   * foreign_keys is switched OFF before BEGIN. reports,
--     report_status_events, audit_log and sessions all REFERENCE
--     users(user_id); DROP TABLE with enforcement on performs an implicit
--     delete against them. The pragma is per-connection and is a no-op
--     inside a transaction, which is why it comes first.
--   * Order is create-new, copy, drop-old, rename-new. Renaming the old
--     table first would repoint the four child tables at it.
--   * The copy uses an EXPLICIT column list, never SELECT *.
--   * Every assertion is a row inserted into a temp table whose CHECK
--     only accepts 1. A false assertion fails the INSERT; with .bail on
--     the script stops there, the connection closes with the transaction
--     still open, and SQLite rolls the whole rebuild back.
--   * DROP TABLE does not fire users_no_delete and also removes it, so
--     the trigger is recreated inside the same transaction.
--
-- NOT IDEMPOTENT. Run once. A second run stops at the first assertion
-- (the DDL would no longer differ) and rolls back.

.bail on
.timeout 10000

PRAGMA foreign_keys = OFF;

CREATE TEMP TABLE assert_007 (
    label TEXT NOT NULL,
    ok INTEGER NOT NULL CHECK (ok = 1)
);
CREATE TEMP TABLE before_007 (n INTEGER NOT NULL);

BEGIN IMMEDIATE;

INSERT INTO before_007 SELECT count(*) FROM users;

CREATE TABLE users_new (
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
);

-- The DIFF, not only the count. Undo the two intended edits (the
-- temporary table name and the added role) on the new DDL; what is left
-- must equal the old DDL byte for byte.
INSERT INTO assert_007
SELECT 'new DDL differs from old',
       (SELECT sql FROM sqlite_master WHERE type='table' AND name='users_new')
    <> (SELECT sql FROM sqlite_master WHERE type='table' AND name='users');
INSERT INTO assert_007
SELECT 'new DDL differs from old ONLY in the role list',
       replace(
           replace(
               (SELECT sql FROM sqlite_master WHERE type='table' AND name='users_new'),
               'CREATE TABLE users_new (', 'CREATE TABLE users ('),
           '''pricing_clerk'',''data_entry'',''admin''',
           '''pricing_clerk'',''admin''')
     = (SELECT sql FROM sqlite_master WHERE type='table' AND name='users');

INSERT INTO users_new
    (user_id, full_name, username, password_hash, role, branch,
     is_active, created_at, deactivated_at, must_change_password)
SELECT user_id, full_name, username, password_hash, role, branch,
       is_active, created_at, deactivated_at, must_change_password
  FROM users;

INSERT INTO assert_007
SELECT 'row count carried over',
       (SELECT count(*) FROM users_new) = (SELECT n FROM before_007);
INSERT INTO assert_007
SELECT 'no row lost or altered',
       NOT EXISTS (
           SELECT user_id, full_name, username, password_hash, role, branch,
                  is_active, created_at, deactivated_at, must_change_password
             FROM users
           EXCEPT
           SELECT user_id, full_name, username, password_hash, role, branch,
                  is_active, created_at, deactivated_at, must_change_password
             FROM users_new);
INSERT INTO assert_007
SELECT 'no row invented',
       NOT EXISTS (
           SELECT user_id, full_name, username, password_hash, role, branch,
                  is_active, created_at, deactivated_at, must_change_password
             FROM users_new
           EXCEPT
           SELECT user_id, full_name, username, password_hash, role, branch,
                  is_active, created_at, deactivated_at, must_change_password
             FROM users);

DROP TABLE users;
ALTER TABLE users_new RENAME TO users;

CREATE TRIGGER users_no_delete BEFORE DELETE ON users BEGIN SELECT RAISE(ABORT, 'users must be deactivated, not deleted'); END;

INSERT INTO assert_007
SELECT 'row count after rename',
       (SELECT count(*) FROM users) = (SELECT n FROM before_007);
INSERT INTO assert_007
SELECT 'users_no_delete trigger is back',
       (SELECT count(*) FROM sqlite_master
         WHERE type='trigger' AND name='users_no_delete' AND tbl_name='users') = 1;
INSERT INTO assert_007
SELECT 'users_new is gone',
       NOT EXISTS (SELECT 1 FROM sqlite_master WHERE name='users_new');
INSERT INTO assert_007
SELECT 'no foreign key violations',
       NOT EXISTS (SELECT 1 FROM pragma_foreign_key_check);

COMMIT;

PRAGMA foreign_keys = ON;
SELECT label, ok FROM assert_007;
