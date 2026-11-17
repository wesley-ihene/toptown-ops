# Note on 006_rail_register_bena_road.sql - written 17 November 2026

006 is committed verbatim and must not be edited: it is the record of
what was run. Its header still reads "DRAFT for review" and names the
file as `<NNN>_rail_register_bena_road.sql`. Both are out of date. This
note corrects the record without touching the file.

## Status: APPLIED to the live database

Verified 17 November 2026 against data/capture.sqlite3, opened read-only:

- rail_register holds 120 rows for bena_road across 35 rail codes.
- 006 contains 120 bena_road value rows.
- Every one of those 120 live rows has created_at 2026-11-16 17:49:59
  (UTC, the column default), which is 18:49:59 CET on 16 November.
- All 120 live rows have an owner_staff_id.

Inferred, not verified: that the file as committed is byte-for-byte the
file that was run. Its modification time is 16 November 18:49 CET, the
same minute as the rows above, and nothing else points the other way.
There is no log of the command itself.

sha256 of 006 as committed:
7a55cc0bca4dcf829f22ec9f22b75f50ee46d274c30b5865b4efed3826e2672a

## What to read the header as

- "DRAFT for review" - no longer true. Applied 16 November 2026.
- "<NNN>" - the number is 006.
- "Before running: check every owner name" - already run. Do not run
  006 again on the live database expecting a change; its inserts are
  INSERT OR IGNORE.
