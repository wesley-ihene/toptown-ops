# Rail Count form — Luvalave pilot. Engineering spec.

Scope: Luvalave only. Do not add other branches until the form, the
increase query and Erick's list are working here.
Daily list owner: Erick Tobby (acting supervisor, Luvalave).

## Non-negotiables

1. Note text is stored verbatim. Never edited, trimmed or replaced.
2. No silent fallbacks. An unresolved line name or a low-confidence
   value is flagged, never matched to the nearest candidate.
3. Three tiers of evidence, never blended, each labelled in every output:
   - observed  = what a person counted
   - inferred  = what arithmetic implies (call it "implied movement",
                 never "sold")
   - confirmed = till takings only, and only at branch level
   No rail ever gets a confirmed sales figure. Do not compute one.
4. No transfer-in or transfer-out fields on the form. Movement in is
   detected and queried instead.
5. Attribution: every submission records the submitting identity AND
   the person who counted.

## 1. The register is DATA, not config

Put it in SQLite, not in config/branch_rails.json. Aliases and new lines
are added weekly; a config file would need a restart each time, and a
config-versus-memory mismatch is what made Luvalave invisible for 20
days in August.

Tables (names indicative):
- rail_register: branch, rail_code, rail_label, line_code, line_label,
  owner_staff_id, active, as_found_date
- rail_line_alias: branch, rail_code, alias_text, line_code, added_by,
  added_at
- rail_count: id, branch, rail_code, line_code, count_date, count_time,
  pieces, display, oldest_tag_week, oldest_qty, note_verbatim,
  submitted_by, counted_by_staff_id, on_behalf_of, unresolved_line,
  created_at
- rail_increase_query: id, rail_count_id, previous_pieces, pieces,
  increase, source_code, source_text, qty_confirmed, raised_at,
  answered_by, answered_at, state
- rail_exception: id, branch, rail_code, line_code, trigger_code,
  figure, tier, owner_staff_id, due_date, state, outcome_text,
  closed_at, threshold_in_force

rail_count is append-only. A correction is a new row that supersedes,
never an update in place.

## 2. Form fields, per line

Rail        dropdown from rail_register. Required.
Line        dropdown from that rail's lines. Free text only if new;
            free text sets unresolved_line=true and raises an exception.
Pieces      integer >= 0. Required.
Display     integer >= 0. MUST be <= Pieces. Display is the part of
            Pieces on the stand, not additional to it.
Oldest tag  dropdown of weeks. See section 3.
Oldest qty  integer >= 0. MUST be <= Pieces.
Note        free text, optional, stored verbatim.

Header per submission: branch (fixed Luvalave), date, time,
submitting identity, counted-by, posting-on-behalf-of.

Validation is server-side against the register, with clear errors.

## 3. Oldest tag stores a WEEK, not a colour

Do not offer five colours. The colour calendar repeats every five weeks
and stock outlives five weeks, so one colour already means two ages.
Offer the last 6 to 8 issued weeks as colour-and-week pairs, newest
first, plus "Older / unknown week". Store the week.

Seed the calendar table (Saturday to Friday):
  26/09-02/10 Orange
  03/10-09/10 Blue
  10/10-16/10 Green
  17/10-23/10 Red
  24/10-30/10 Milky White
Extended every Saturday. Nothing in code derives a sequence of its own.
Finding 17/11/2026, recorded not fixed: live holds 8 weeks, 001 seeds 5,
and no migration adds the other 3 (31/10, 07/11, 14/11), so 001-006 on
an empty database do not reproduce the production calendar.

## 4. Line pre-population

Pre-populate the LINE LIST for the chosen rail, so a line cannot vanish
from a count. A sold-out line is entered as 0 and stays on the list.

Do NOT pre-fill or display yesterday's Pieces. It anchors the counter
and the cheapest way to file becomes retyping what is on screen.

## 5. Increase query

Compare Pieces with the most recent accepted count for the same
branch + rail_code + line_code.

Decrease or no change: accept as implied movement (inferred), UNLESS
the Note indicates a transfer out, a damage removal or a recount. A
Note that contradicts the arithmetic suspends the figure for Erick.

Increase: store the submission, but quarantine the increase. It is not
movement, it does not feed weeks of supply, and a query is raised.

The query asks for SOURCE and QUANTITY. Source alone validates the
direction but not the arithmetic:
   implied movement = opening + answered_in - closing
Source options: bale release | mixed rail | another rail | another
branch | recount | found stock | other (text).

Relay is manual. No outbound WhatsApp, no bot. The query appears on
Erick's list; he asks the owner and records the answer. Never adjust a
count automatically, and never close a query automatically.

Auto-match, propose only: an unexplained increase on one rail the same
day as an unexplained decrease on another, in a comparable line, is
probably an in-shop move. Propose the pair to Erick. He confirms.

## 6. Erick's daily list (read-only view)

Completeness FIRST, every day:
  X of Y rails filed | rails not filed | lines not filed within a rail
  that did file | unresolved line names | submissions on behalf

Then exceptions only, four kinds:
 1 Non-moving oldest qty: oldest-week qty fell under 10% in 7 days.
   Observed. Include "movement without ageing": the line total falls
   while the oldest-week qty does not.
 2 Stagnant line: implied movement under 10% of pieces over 7 days.
   Inferred. SUPPRESSED while any increase query on that line is open.
 3 Unanswered increase query, with age in days.
 4 Notes: show EVERY non-empty note, verbatim, unclassified. Do not
   build a filter to decide which note is useful.

Every figure carries its tier. Every exception carries an owner and a
due date. Store threshold_in_force on each exception so the one-month
calibration measures what was actually applied.

## 7. Exception register states

open | queried | proposed | awaiting rate | approved | executed | closed

"awaiting rate": ladies is half price and executes. Men's items and
boys' shorts have no rate, so proposals park here and keep ageing. The
list shows the standing total: proposals, pieces, categories, days open.
Closing requires an outcome, not a tick: pieces, rate, what moved after.

## 8. Access

Rail owners: individual PIN, mapped to a staff record and that person's
rails. A rail_owner role needs adding to the role set. Confirm every
name against the staff roster before issuing a PIN.
Supervisors and management keep full accounts.
on_behalf_of is required when a supervisor files for an owner, and must
appear on the record and on every report.

## 9. Release sequence

1 sqlite3 .backup of capture.sqlite3, and verify the backup. A file
  copy can miss WAL data.
2 Apply the additive, reversible migration.
3 Seed the register and the colour calendar.
4 sudo systemctl restart toptown-capture.
5 Verify by LOADING THE FORM through the running service. Reading
  configuration is not verification.

## 10. Deferred, do not build

Other branches. IOI Colony changes. Outbound WhatsApp. Any automated
decision about a queried increase. Value or capital figures of any kind
— ranking is by weeks of supply only and must be labelled time-based,
not value-based. Rail capacity bands (90/60 recorded, not applied).
