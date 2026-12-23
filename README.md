# holotheca-query-duckdb (prototype)

Optional, standalone DuckDB analysis bridge.  It is not linked into
`holotheca.exe`; the base CLI and core libraries have no DuckDB dependency.

## What it does

`holotheca-duckdb <bundle.holobundle> "<read-only SQL>"` embeds DuckDB through
its C API, registers the streaming table function
`read_holobundle('path', 'table')` backed by the same `holo-query` cursor used
by native SQL, and exposes every catalog table as an in-memory view.  Queries
can therefore use normal DuckDB SQL over a Holobundle without importing or
copying the data:

```powershell
holotheca-duckdb data/bundles/shenbao.holobundle `
  "SELECT year, COUNT(*) AS total FROM articles WHERE year >= 1946 GROUP BY year ORDER BY year"

holotheca-duckdb data/bundles/recipes.holobundle `
  "SELECT 'recipes' AS src, COUNT(*) AS n FROM main.recipe UNION ALL SELECT 'incense' AS src, COUNT(*) AS n FROM inc.formula ORDER BY src" `
  --attach inc=data/bundles/incense-formulas.holobundle
```

The table function pushes projections into the bridge (`SELECT year, ...`
reads only `year` from the row metrics), streams typed `DataChunk`s (up to 2048
rows per call) from `holo_query_next_batch`, and never loads a full table.
DuckDB then handles complex joins, window functions, richer aggregates and
parallel/out-of-core operators within its configured budget.

## Side-effect sandbox (prototype scope)

* In-memory database by default (`duckdb_open_ext(NULL, ...)`); no file-backed
  database is created.
* Only bundles explicitly named on the command line are readable by the table
  function.  The primary bundle is exposed in DuckDB's default `main` schema;
  each repeated `--attach alias=bundle-path` creates schema `alias` with views
  for that bundle.  `read_holobundle(path, table)` rejects any path that is not
  an exact match for the primary or one of those `--attach` paths, even if the
  file exists.  Reserved `main` aliases, duplicate aliases (case-insensitive)
  and malformed `alias=path` values are rejected before opening DuckDB.
* `enable_external_access=false`, `autoinstall_known_extensions=false`,
  `autoload_known_extensions=false`, `allow_unsigned_extensions=false`.
* Configuration is locked (`SET lock_configuration=true`) after view creation,
  so user SQL cannot relax the sandbox or change memory/thread/temp limits.
* `--memory-limit`, `--threads`, and `--temp-dir` set DuckDB limits.  Temporary
  files, when DuckDB needs them for sorting/spilling, can only use the given
  directory (create it beforehand; it should be a private/isolated directory).
* The bridge accepts one statement whose first keyword is `SELECT`, `WITH` or
  `EXPLAIN` and rejects semicolons followed by further text.  `COPY`, `ATTACH`,
  `INSTALL`, `LOAD`, `SET`, DDL/DML and multiple statements are rejected before
  reaching DuckDB.  Table-function callbacks only read the explicitly passed
  Holobundle.
* `--abort-after N` stops the streamed row output once N rows have been
  emitted, closes the JSON array, destroys the streaming result/pending
  statement and exits non-zero with `cancelled by consumer after N row(s)`.
  `N=0` emits `[]`.  This is deterministic row-stream cancellation, not a
  signal handler.
* `--timeout-ms N` (Windows prototype) starts a watchdog thread before query
  execution; at the deadline it calls `duckdb_interrupt(connection)`.  A
  timed-out streaming result closes any partial JSON array, exits non-zero and
  reports `timeout after N ms; query interrupted`.  Interrupts are cooperative:
  a single long-running DuckDB operator may only observe the interrupt when it
  returns a chunk/task, so elapsed time can exceed N; temp files are still
  cleaned on teardown.  The option is rejected on non-Windows builds.
* While a user query is active, a Windows console control handler catches
  `CTRL_C_EVENT` / `CTRL_BREAK_EVENT`, marks the interrupt and calls
  `duckdb_interrupt(active_connection)`.  Partial streamed JSON is closed
  validly and the process exits non-zero with
  `query interrupted by console signal`.  The bridge re-enables CTRL+C for
  newly created process groups via `SetConsoleCtrlHandler(NULL, FALSE)`;
  outside the query window (or on unhandled close/logoff events) normal console
  behavior applies.
* `HOLO_SQL_IO_STATS=1` makes the bridge print one `{"io_stats":{...}}` line to
  stderr after the user query, using the shared bundle reader counters
  (`blocks_loaded`, `cache_hits`, `block_header_bytes`, `stored_payload_bytes`,
  `raw_block_bytes`, `raw_blocks`, `compressed_blocks`).  On Shenbao annual
  grouping both engines reported identical 47,752 blocks / 1,505,176,290
  stored payload bytes / 3,129,475,072 raw block bytes; native `COUNT(*)`
  used 0 blocks (catalog) while DuckDB's `COUNT(*)` scanned 47,752.

## Build (local prototype)

Requires the DuckDB C headers and import/shared library, plus the static
`holobase.lib` produced by `zig build -Doptimize=ReleaseFast` in
`holotheca-components-base`:

```powershell
# DuckDB headers: duckdb.h from the DuckDB source/API package
# DuckDB library: libduckdb (duckdb.dll + import library) for the target ABI
zig cc -std=c99 -O2 -I <duckdb-include> -I ../holotheca-components-base/include `
  -I ../holotheca-spec/include src/main.c `
  ../holotheca-components-base/zig-out/lib/holobase.lib -L <duckdb-lib> -l:libduckdb.a `
  -o holotheca-duckdb.exe
```

At runtime the platform loader must find the DuckDB shared library.  In the
local test environment the DuckDB 1.1.3 Python wheel (`cp313` extension module)
was used as the shared library and its import library was generated with
`dlltool`; that Python extension also imports `python313.dll`, so the local
smoke test runs with that runtime DLL beside the executable (or on `PATH`).
The v0.3.0 prototype was tested with this DuckDB 1.1.3 configuration on Windows.
Other library distributions and POSIX signal handling have not been fully verified.

## Verified prototype results

* Synthetic and real Shenbao queries (`GROUP BY`, `ORDER BY`, window `RANK()`,
  `LIKE` filters, `COUNT(*)`, projections) matched native/DuckDB results.
* `SELECT year, COUNT(*) ... WHERE year >= 1946 GROUP BY year ORDER BY year` on
  `shenbao.holobundle` returned 1946=51493, 1947=58043, 1948=66481, matching
  the independent oracle and native SQL.  The bridge scan took ~42 s in the
  local prototype (row-wise bundle read + per-batch conversion + DuckDB).
* Sandbox checks: `COPY ... TO` and `SET enable_external_access=true` are
  rejected by the read-only gate; `read_csv('...')` fails with DuckDB
  "Permission Error: Scanning ... is disabled through configuration".
* Result output uses DuckDB 1.1.3's streaming pending result API with a
  `to_json(t)` wrapper: chunks are printed and flushed incrementally instead of
  materializing the whole JSON result first.  A local probe of
  `SELECT id, text FROM recipe` (4923 rows, ~1.45 MB JSON) produced its first
  chunk at ~52 ms and finished at ~276 ms.  Aggregation/ORDER BY operators can
  still require their full input before the first result chunk.
* Full `shenbao.holobundle` measurements (2,488,105 articles; 256 MB DuckDB
  budget, one thread) gave matching 69-row results: annual aggregation took
  native 19.0 s vs DuckDB 9.7 s (peak 26.8 vs 24.5 MiB); article-issue JOIN
  20.2 s vs 10.3 s (peak 51.1 vs 166.0 MiB); both temp=0.  Cross-bundle
  COUNT totals favored native metadata-aware counts (about 0.1 s for two
  processes vs DuckDB 11.0 s scanning rows), so DuckDB is not universally faster.
* `COUNT(*)` projection pushdown can send the `UINT64_MAX` row-id sentinel as
  the only projected column.  The bridge now fills a BIGINT row-id vector
  instead of treating that position as table column zero; this fixed heap
  corruption on tables whose first column is TEXT.  Regression:
  `SELECT COUNT(*) FROM inc.ingredient` (first column `name` TEXT) = 822.
* `tests/test_duckdb_bridge.py` verifies 12 cases on the Windows prototype:
  primary streaming views (`recipe` = 4923 rows), explicit `--attach` schema and
  cross-bundle aggregation (`inc.formula` = 829 rows alongside `main.recipe`),
  rejection of an unselected bundle path passed directly to `read_holobundle`,
  rejection of reserved/duplicate aliases, pre-DuckDB `COPY` rejection, and
  streaming JSON output for a CTE plus a full 4923-row scan, and `--abort-after`
  with N=5 / N=0 partial JSON + non-zero exit behavior, and the TEXT-first-column
  `COUNT(*)` row-id projection regression, and a `--timeout-ms 100` long-stream
  interrupt returning closed, valid partial JSON, and `CTRL_C_EVENT` cancelling
  a long stream with valid partial JSON + non-zero exit (the signal case is
  skipped by the test on non-Windows hosts).

## Limitations

* Multiple explicit bundles are supported through repeated `--attach alias=path`
  (views under schema `alias`); persistent DuckDB databases and unlisted or
  implicit files remain unsupported by design.
* TEXT columns are emitted as DuckDB VARCHAR.  ZIM-like or legacy TEXT values
  containing bytes that are not valid UTF-8 cannot be represented losslessly as
  VARCHAR; the bridge reports the column name instead of replacing bytes.  The
  bundled `recipes` sample has such rows in `recipe.text`; projection pushdown
  lets queries that avoid that column run.
* Output is streamed and cooperative `--abort-after` / `--timeout-ms` / Windows
  console Ctrl+C cancellation works.  Interrupt latency remains cooperative
  (a low-memory 500k-row descending sort still took about 5.1 s to return after
  a 100 ms deadline, with temp cleanup verified); console close/logoff events
  and non-console termination (e.g. hard kill) are not intercepted, and POSIX
  signal handling is not wired.  Closing the process/cursor releases resources.
* Type mapping uses declared column classes: INTEGER -> BIGINT, REAL -> DOUBLE,
  TEXT -> VARCHAR, BLOB -> BLOB.  Columns with empty/unknown declarations map
  to VARCHAR and report a clear error if a different runtime class appears.
