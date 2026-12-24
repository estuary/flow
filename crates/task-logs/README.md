# Task logs

Reads one authorized JSON-lines journal. The caller supplies a Gazette client,
journal name, limits, and exact filters. The API owns authorization and cursor
signing.

* `scan::open` pins the retained floor and write head. `scan::scan` reads
  history backwards below that head or follows appends forwards from it.
  Each emitted batch has a resumable byte position. Dropping the stream
  cancels the read. An empty suspended journal keeps its resumption
  offset. Refresh `Cursor::head` when resuming a follower. A timeout
  below that head without any progress signals a stall.
* `window` frames bounded input and keeps the newest matches of a backward
  read. A checkpoint covers only delivered rows and fully decided misses.
  Persisted fragments are decoded forwards. Scanning one again consumes
  the work budget again.
* `matcher` checks each event timestamp, level, and literal text in decoded
  messages and structured fields. An unreadable line increments the skipped
  count. Truncated output still includes the matching excerpt.

History is complete only at `Stop::Exhausted` with no skipped records.
The floor may be above zero due to retention. A gap or stall needs user
attention. Limit, byte and time stops can be continued with the last cursor.

Run `mise run build:gazette` then `mise exec -- cargo nextest run -p task-logs`
for the local broker tests.
