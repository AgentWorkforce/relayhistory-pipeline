# Task-title cap: which sessions to reconcile

The task-title change (7f45e18a, b83af25f, d09dc486) changes the projected `task_title` for some records. Nothing
here runs anything. It defines the set of sessions whose indexed documents and directory events can hold the
old value. Reconcile that set before anyone treats indexed titles as current. The set deliberately includes
some sessions that did not change.

## Old and new rule

| Record kind | Before (main at 151f048b) | After (d09dc486) |
|---|---|---|
| `trajectory` | Any non-null `task_title` was stringified, uncapped: objects and arrays as JSON, numbers (negative and fractional included) and booleans as text, empty and whitespace-only strings kept. | Only a string. Cut to 200 code points, then null when the kept part is blank. |
| Every other kind | A string, null when blank, then cut to 200 code points (so 200 blank code points followed by text gave a blank title). | The same as `trajectory`. |

## The set: every session with at least one record matching either rule

1. A `trajectory` record whose payload has a `task_title` key with a non-null value that is **not** a string of
   1 to 200 code points with a non-whitespace code point. This covers non-strings of every JSON type, empty and
   whitespace-only strings, and strings over 200 code points.
2. A record of any other kind whose `task_title` is a string **longer than 200 code points**. Only those whose
   first 200 code points are blank changed. Taking every long string keeps the filter simple and conservative.

Judge length in Unicode code points, not UTF-16 units or bytes. Judge whitespace on the raw payload value with
JavaScript `String.prototype.trim()` semantics (the projection's own test: `value.trim() === ""`), which strips
the ECMAScript WhiteSpace and LineTerminator code points. PostgreSQL `btrim` or a regex `\s` class is a different
set; don't substitute either.
Neither rule depends on a session's other records, so evaluate the filter over typed source records (the stored
relayhistory payloads), not over indexed documents. An indexed document already holds the projected, possibly
stringified, value and can't tell a JSON `true` from the string `"true"`.

## Reconcile whole sessions

For each session in the set, rebuild everything derived from its titles, for the whole session, not just the
matching records:

- the session's canonical index pass, which rewrites ClickHouse `transcript_events`, OpenSearch and Postgres
  search documents (the canonical row fingerprint covers `task_title`, so the pass sees the change);
- its `session_directory` events, so the winning title and its locator are chosen again from all of its records;
- anything keyed on the directory title, such as task-title work groups, after both are rebuilt.

The directory keeps the latest non-null title. A record that now projects null can hand the title back to an
earlier record, so a partial rebuild can leave a title that is neither the old nor the new answer.

## Check

Compare the old and new projection of every record (both trees, the same typed source) for two samples:

- sessions **in** the set, after reconciling: each session's directory title must equal the latest non-null new
  title;
- sessions **outside** the set, drawn at random from the same scope: there must be no title difference at all. A
  difference here means the filter missed a case. Widen the set and reconcile again before treating titles as
  current.

Sampling only selected sessions can't detect omissions.
