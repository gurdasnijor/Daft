# Audit: Lance catalog, incremental refresh and checkpoints

An independent audit of the Lance catalog (`daft/catalog/__lance.py`), the incremental refresh path of SQL materialized views, and the checkpoint code they use, on fork `main` at `b6c62c75b`. Each finding gives the code location, what upstream offers, a measurement and how to repeat it.

**Nothing here is hosted readiness.** Every measurement ran on ms01 against one local SeaweedFS 4.59 S3 server or local disk, with tables of a few rows. Request counts carry over to a real object store. Wall times do not, and every race window measured here is wider on a real store. No real object store, no real credentials, no REST namespace and no large table was used. Each finding says what its check bypasses.

## Result

Two findings should block relying on incremental views on S3 as they are:

1. **Two processes refreshing one incremental view duplicate its rows, and both report success** (finding 1). 10 of 10 trials, four copies of every new row.
2. **The cost of an incremental refresh grows with every refresh**, quadratically when the source was created by this catalog (finding 2). 148 requests for the first one-row refresh, 2,643 for the fortieth.

A third is an error path that hangs: when the S3 endpoint accepts connections and does not answer, or drops packets, every statement including a scheduled pass was still waiting when it was killed after 10 minutes (finding 3).

The rest are cost and consistency findings with an upstream mechanism available for each.

**Status.** Findings 1 and 2 are fixed by [gurdasnijor/Daft#19](https://github.com/gurdasnijor/Daft/pull/19), merged into `main` at `8dd684b2b` on the captain's instruction, and measured below under each finding on the same local server. It also removes the checkpoint-store cause of finding 8. It has not been run against a real object store. Findings 3 to 7, 9 and 10 are open.

| # | Finding | Severity |
| --- | --- | --- |
| 1 | Two refreshers of one incremental view on S3 duplicate rows silently | Critical |
| 2 | Incremental refresh cost and checkpoint storage grow without bound | High |
| 3 | An S3 endpoint that stops answering hangs every statement for more than 10 minutes | High |
| 4 | The connector describes a namespace table twice per open and once more per fragment | Medium |
| 5 | A view gains one fragment per refresh and is never compacted | Medium |
| 6 | Every table method opens the table again, so one statement can see two versions | Medium |
| 7 | The Lance path receives 10 of the 21 S3 settings the checkpoint path receives | Medium |
| 8 | Incremental views are refused on anything but S3 or a local POSIX directory | Medium |
| 9 | A table lookup checks existence twice | Low |
| 10 | `CREATE TABLE` cannot pass a creation option to Lance | Low |

## What was tested

| | |
| --- | --- |
| Daft fork | `main` `b6c62c75b` (current `main` `09708a8b1` differs only in CI files and the README), Depot CI wheel `0.7.26+sql.1798587811.gb6c62c75b3`, Python sources from this worktree |
| PR 15 | [gurdasnijor/Daft#15](https://github.com/gurdasnijor/Daft/pull/15), Depot CI wheel `0.7.26+sql.1798589747.gcc74d6a6d2` (code at `651647c55`) |
| PR 19 | [gurdasnijor/Daft#19](https://github.com/gurdasnijor/Daft/pull/19), Depot CI wheel `0.7.26+pr` built from `732774cfc`, the merge of its head `68a7f993c` into `main` `b34461199`. `main` `8dd684b2b` is the same merge of the same two commits. |
| Connector | `gurdasnijor/daft-lance` `732e89b` (the pinned `eefc4ab` plus CI and README changes only) |
| Libraries | PyLance 15.0.0, lance-namespace 0.13.0, PyArrow 25.0.1 |
| Upstream Daft | fork point `50b3f1208` (2026-09-11) and `origin/main` `865feff8c` (2026-11-08). Each reference says which. |
| Upstream connector | `daft-engine/daft-lance` fork point `3283583` (2026-10-08) and `main` `8a0a19b` (2026-12-15) |
| Storage | SeaweedFS 4.59 `weed mini` on 127.0.0.1, or local disk where stated |
| Runner | native |

Requests are counted by the server (`SeaweedFS_s3_request_total` for the test bucket), not by the client. Dataset opens are counted by wrapping `lance.LanceDataset.__init__`, namespace calls by wrapping the namespace client. See [`probes/audit_lib.py`](lance-catalog-audit/probes/audit_lib.py).

To repeat any probe, start an S3-compatible server, then:

```bash
export AUDIT_S3_ENDPOINT=http://127.0.0.1:<port> AUDIT_S3_METRICS=http://127.0.0.1:<metrics-port>/metrics AUDIT_S3_BUCKET=<bucket>
export DAFT_RUNNER=native PYTHONPATH=<daft-lance checkout>
python docs/sql/lance-catalog-audit/probes/<probe>.py [arguments]
```

Outputs are next to the probes, named `<probe>.<arguments>.<build>.out`. `main` is the main wheel, `pr15` the PR 15 wheel, `pr19` the PR 19 wheel.

## Findings

### 1. Two refreshers of one incremental view on S3 duplicate rows silently

**Severity: critical.** Wrong rows in the view, no error, no way to detect it afterwards except by counting.

**Where.** `daft/catalog/__lance.py:313-318`: `_view_lock` takes a file lock for a local directory and does nothing for S3. `_publish_incremental` (`:332-370`) then reads the view's definition, compares it with the one the refresh planned against, and appends. Nothing stops a second writer between the comparison and the append. The connector's idempotence check (`daft_lance/lance_data_sink.py:613-623`) is also a read followed by a write. Both refreshers share one checkpoint store per view generation, and each commit publishes every staged file it finds there (`lance_data_sink.py:568`), which is why each new row appears four times and not two.

**Measurement.** Each trial adds one source row and starts two separate Python processes that run the same statement at an agreed instant.

| Each writer runs | View | Trials with wrong rows | What the writers reported |
| --- | --- | --- | --- |
| `REFRESH MATERIALIZED VIEW v` | incremental | **10 of 10**, 4 copies of each new row | both `ok` |
| scheduled pass | incremental | **10 of 10**, 4 copies of each new row | both `refreshed` |
| scheduled pass, PR 15 wheel | incremental | **5 of 5**, 4 copies of each new row | both `refreshed` |
| `REFRESH MATERIALIZED VIEW v` | full | 0 of 10 | one `ok`, one `CommitConflictError` |

After 10 trials the incremental view held 40 rows where 11 were expected. Outputs: [`probe_two_writers.refresh.main.out`](lance-catalog-audit/probes/probe_two_writers.refresh.main.out), [`.pass.main.out`](lance-catalog-audit/probes/probe_two_writers.pass.main.out), [`.pass.pr15.out`](lance-catalog-audit/probes/probe_two_writers.pass.pr15.out), [`.full.main.out`](lance-catalog-audit/probes/probe_two_writers.full.main.out).

The restriction is documented: `docs/sql/statements/materialized_view.md:113` says "Use one writer per view on object storage." Nothing enforces it. A second scheduler replica, a scheduled pass that overlaps the previous one, or a manual `REFRESH` during a pass is enough.

**Upstream.** Lance already keeps two writers apart when the commit is one that conflicts. A full view is replaced with an `Overwrite`, and Lance refuses the second one (row 4 above). An `Append` never conflicts with another `Append`; that is Lance's design. Lance's mechanism for keyed inserts is a declared primary key (field metadata `lance-schema:unenforced-primary-key`, PyLance 15.0.0 `lance/dataset.py:2515` and `:5718`) with `merge_insert`. Measured with PyLance alone, two writers starting from the same version and publishing the same key ([`probe_lance_commit_conflicts.out`](lance-catalog-audit/probes/probe_lance_commit_conflicts.out)):

| Commit | No primary key | Key column declared as primary key |
| --- | --- | --- |
| `Append` | both commit, 2 copies | both commit, 2 copies |
| `Update` with only new fragments | both commit, 2 copies | both commit, 2 copies |
| `merge_insert`, insert when not matched | both insert, 2 copies | second inserts 0 rows, 1 copy |
| `merge_insert`, both staged, then both committed | both commit, 2 copies | second gets `CommitConflictError`, 1 copy |
| Rerun of an already published batch plus one new row | (duplicates remain) | inserts 1 row |

So with the view's key column declared as its Lance primary key and the refresh published with `merge_insert`, Lance itself rejects or absorbs the second writer, and a rerun after a crash inserts nothing twice. This needs no lock, no key store and no setting of ours. The connector has no `merge_insert` write today, in the fork or upstream.

**What `merge_insert` costs.** PyLance alone on the S3 server, one row published per round into a growing table ([`probe_merge_insert_cost.out`](lance-catalog-audit/probes/probe_merge_insert_cost.out)): a plain append is 6 requests at round 1 and at round 40. `merge_insert` on the primary key is 7 at round 1 and 46 at round 40, one more GET per fragment the table holds, because it reads the key column of every fragment. With the table compacted every 10 rounds it stays at 16 or below. A BTREE index on the key made no difference at this size.

**What the primary key does not cover.** Lance refuses the second commit only when both add the same key ([`probe_merge_insert_races.out`](lance-catalog-audit/probes/probe_merge_insert_races.out), PyLance alone, local disk). Two `merge_insert` commits from the same version that add different keys, or of which one adds nothing, both commit, with `max_retries=0` as with the default. For a refresh this means: a refresher with no rows to add does not conflict with another, and when the one that read the older source version commits last, the view records the older version. The next refresh evaluates the source rows between the two versions again and adds none of them twice. A full replacement after a concurrent `merge_insert` is refused at `max_retries=0` and replaces the table at the default; a `merge_insert` after a concurrent replacement is refused either way.

**Fix: [gurdasnijor/Daft#19](https://github.com/gurdasnijor/Daft/pull/19), merged.** The view's `incremental_key` column is declared as its Lance primary key and a refresh publishes with `merge_insert`, its rows and its new source version in one commit. Same probe, same server, PR 19 wheel:

| Each writer runs | View | Trials with wrong rows | What the writers reported |
| --- | --- | --- | --- |
| `REFRESH MATERIALIZED VIEW v` | incremental | **0 of 10** | one `ok`, one "Concurrent refresh changed the view. Replan the refresh" |
| scheduled pass | incremental | **0 of 10** | one `refreshed`, one `failed` with the same message |
| `REFRESH MATERIALIZED VIEW v` | full | 0 of 10 | one `ok`, one `CommitConflictError` |

Outputs: [`probe_two_writers.refresh.pr19.out`](lance-catalog-audit/probes/probe_two_writers.refresh.pr19.out), [`.pass.pr19.out`](lance-catalog-audit/probes/probe_two_writers.pass.pr19.out), [`.full.pr19.out`](lance-catalog-audit/probes/probe_two_writers.full.pr19.out). The fix changes what `incremental_key` means: it must be a non-null column of the view, and a later source row whose key the view holds is evaluated and then not added. The key is not otherwise enforced: creating the view and `REFRESH ... FULL` store every row the query yields, duplicates included, and two rows with the same new key in one refresh are both added.

LanceDB's own materialized view refresh (commit `738d02a`, `rust/lancedb/src/materialized_view/refresh.rs`) uses the same Lance conflict check with one constant key per view in the commit's inserted-rows filter, which needs no key column in the data. PyLance 15.0.0 exposes that filter read-only (`lance.InsertedRowsFilter` has only a private constructor), so it is not available to this catalog without private API or Rust.

**Bypasses.** Two processes on one machine against a local server, tables of a few rows. The commit-conflict and race tables ran on local disk with the two writers one after the other from handles opened before either wrote. A settings change (`ALTER MATERIALIZED VIEW`) racing a refresh on S3 is not measured on either build.

### 2. Incremental refresh cost and checkpoint storage grow without bound

**Severity: high.** A view refreshed every few minutes reaches thousands of requests per refresh within days.

**Where.**

- `daft/catalog/__lance.py:380-382`: `enable_stable_row_ids` is set only when the table being written is a materialized view. A table made by `CREATE TABLE` or `CREATE TABLE AS` does not have it.
- `daft/catalog/__lance.py:294`: the refresh reads only the new rows (`read_lance_changes`, Lance `delta`) when the source has stable row IDs. Otherwise it reads the whole source at the new version and removes rows whose key is in the checkpoint store (`:310`).
- `daft_lance/lance_data_sink.py:613-623`: `_idempotence_key_exists` walks `dataset.get_transactions(version)`, the view's whole history, and runs twice per write (`:647`, `:783`).
- `daft_lance/lance_data_sink.py:568`: each write reads the staged files of the store.
- Nothing deletes from the checkpoint store.

**Measurement.** One source, one incremental view. Each round inserts one row and runs one scheduled pass. 40 rounds.

| | Round 1 | Round 10 | Round 20 | Round 40 | Per round |
| --- | ---: | ---: | ---: | ---: | --- |
| Pass with one new row, source from `CREATE TABLE AS` | 148 | 453 | 983 | **2,643** | +27 at first, +98 by round 40 |
| Pass with one new row, source created with stable row IDs | 151 | 303 | 473 | **813** | +17 |
| Pass with nothing new | 68 | 95 | 125 | 185 | +3 |
| `SELECT * FROM` the view | 26 | 80 | 140 | 260 | +6 |
| Checkpoint objects, source from `CREATE TABLE AS` | 6 | 87 | 272 | 942 | refresh K writes K key files |
| Checkpoint objects, source with stable row IDs | 5 | 32 | 62 | 122 | +3, never removed |

At round 40 without stable row IDs the pass made 2,414 GETs, 182 LISTs and 47 PUTs, and opened the source 41 times, once per fragment. With stable row IDs it opened 13 datasets, the same number as in round 1. PR 15 lowers each number by about 20 and makes the idle pass flat at 21; it does not change either slope (129 → 2,623 and 131 → 793). Outputs: [`probe_history_growth.sql.main.out`](lance-catalog-audit/probes/probe_history_growth.sql.main.out), [`.stable.main.out`](lance-catalog-audit/probes/probe_history_growth.stable.main.out), [`.sql.pr15.out`](lance-catalog-audit/probes/probe_history_growth.sql.pr15.out), [`.stable.pr15.out`](lance-catalog-audit/probes/probe_history_growth.stable.pr15.out).

Changing only how the catalog creates a table, so that `CREATE TABLE AS` passes `enable_stable_row_ids=True`, gives the stable curve exactly (151 → 473 at round 20). That run patches the catalog at run time; it is an experiment on a proposed change, not main's behaviour: [`probe_history_growth.sql-flag.main.out`](lance-catalog-audit/probes/probe_history_growth.sql-flag.main.out).

The remaining +17 per refresh on the stable curve is not separated by cause here. By reading, it is the transaction walk, the checkpoint listing and one more fragment in the view per refresh (finding 5).

**Upstream.**

- Lance: a write enables stable row IDs only when it creates the table (`enable_stable_row_ids`, "ignored for existing datasets"), and `LanceDataset.delta(begin_version, end_version)` needs them. Lance's format documentation describes a migration for an existing table, `Dataset::migrate_to_stable_row_ids` in the Rust API ([Enabling stable row IDs](https://lance.org/format/table/row_id_lineage/#enabling-stable-row-ids)); PyLance 15.0.0 does not expose it, and it was not run here. Measured on local disk ([`probe_row_ids.main.out`](lance-catalog-audit/probes/probe_row_ids.main.out)): without the flag `_rowid` is a row address and changes when the table is compacted, and `delta` fails with "row changes require stable row ids". With it, row IDs are 0, 1, 2, 3 before and after compaction and `delta` returns only the new rows.
- daft-lance: `write_lance` already accepts `enable_stable_row_ids` (`lance_data_sink.py:93`). `read_lance_changes` is fork-only.
- Daft checkpoint store, fork point and `origin/main`: `src/daft-checkpoint/src/store.rs:41-45` states that checkpoint data is "append-only" and that readers see "a monotonically growing set"; committed keys "remain visible for skip-on-rerun" (`:30`). There is no delete or compaction in the crate. It is built to resume one batch job. Upstream `attach_checkpoint` also refuses the native runner (`daft/io/_checkpoint.py:32` at `origin/main`); the fork removed that guard and added a native implementation. Growth under a recurring refresh is the store working as designed, in a use upstream did not design it for.

**Decided by the captain on 2026-12-30** (relayed by the SQL views agent): create every table with stable row IDs; take progress from the source version the view's commit already records, not from the key store; require a stable key and do not keep a slower path for sources without stable row IDs.

**Fix: [gurdasnijor/Daft#19](https://github.com/gurdasnijor/Daft/pull/19), merged.** Every table is created with stable row IDs, a refresh reads Lance `delta` rows since the recorded source version, and the checkpoint store is no longer used by views. Same probe, same server, PR 19 wheel, source from `CREATE TABLE AS` ([`probe_history_growth.sql.pr19.out`](lance-catalog-audit/probes/probe_history_growth.sql.pr19.out)):

| | Round 1 | Round 10 | Round 20 | Round 40 | Per round |
| --- | ---: | ---: | ---: | ---: | --- |
| Pass with one new row | 91 | 100 | 110 | **130** | +1 |
| Pass with nothing new | 61 | 61 | 61 | 61 | 0 |
| `SELECT * FROM` the view | 26 | 80 | 140 | 260 | +6 (findings 4 and 5) |
| Checkpoint objects | 0 | 0 | 0 | 0 | |

The +1 per round is `merge_insert` reading the key column of one more view fragment (finding 1); compaction bounds it (finding 5). On the 4-table catalog of [`probe_statements.pr19.out`](lance-catalog-audit/probes/probe_statements.pr19.out), a scheduled pass with one new row goes from 255 requests to 179 and `CREATE MATERIALIZED VIEW` with a key from 82 to 73.

A source without stable row IDs is refused by PR 19 with an error that says so. That covers tables this catalog created before the change and tables created elsewhere without the flag (Recast's `lance.write_dataset(..., mode="create")` in paseo-stack is one). No write through PyLance 15.0.0 adds them to an existing table; the migration named above is in Lance's Rust API only.

**Bypasses.** One-row refreshes on a local server. The shape of the curves does not depend on the server; the wall time per request does.

### 3. An S3 endpoint that stops answering hangs every statement for more than 10 minutes

**Severity: high.** A scheduled pass does not fail; it stops. Nothing reports it.

**Where.** A Lance catalog statement uses two S3 clients: Lance's (`object_store`, through storage options) for tables and the namespace, and Daft's own for the checkpoint store (`daft/catalog/__lance.py:253`). Neither is given a timeout or retry setting by the catalog, so each runs on its own defaults.

**Measurement.** No timeout or retry setting passed. Each step runs in its own process and is killed after 600 s.

| Endpoint | Lance client (`get_table().version()`) | Daft's S3 client (checkpoint store listing) | Scheduled pass |
| --- | --- | --- | --- |
| Nothing listens on the port (connection refused) | failed after 5.0 s | failed after **198.0 s** | failed after 6.1 s |
| Accepts the connection, never answers | **no result after 600 s, killed** | **no result after 600 s, killed** | **no result after 600 s, killed** |
| Drops packets (`10.255.255.1`) | **no result after 600 s, killed** | **no result after 600 s, killed** | **no result after 600 s, killed** |

The stalled listener was holding 56 connections at the end, so the clients were retrying, not deadlocked. How long they would have gone on is not known: 600 s is where the probe stopped them.

Output: [`probe_unreachable.main.out`](lance-catalog-audit/probes/probe_unreachable.main.out).

Two separate things are shown. First, neither client gives up within 10 minutes on an endpoint that is reachable but silent, so a scheduler that calls `Session.refresh_materialized_views()` on a timer piles up behind the first stuck pass. Second, the two clients disagree even on the simplest failure: a refused connection takes Lance 5 seconds and Daft's client 198 to report. A pass fails fast on a refused connection only because its first request goes through Lance.

**Upstream.** Both sets of defaults are upstream's. `S3Config` has `num_tries`, `connect_timeout_ms` and `read_timeout_ms`; of these only `connect_timeout_ms` reaches Lance (finding 7). Lance has its own retry and timeout storage options; which of them correspond to the `S3Config` fields was not checked here. The direction is to pass what the user set to both clients and add no defaults of our own.

**Bypasses.** Endpoints that are dead from the first request, with default settings. An endpoint that dies in the middle of a refresh, throttling (HTTP 503), and whether `connect_timeout_ms`, `read_timeout_ms` and `num_tries` shorten the wait on each path are not measured.

### 4. The connector describes a namespace table twice per open and once more per fragment

**Severity: medium.** Confirmed by measurement. Reported only; the connector is not changed.

**Where.** `daft_lance/utils.py:180` calls `resolve_namespace_table` (one `describe_table`), then `:213` calls `lance.dataset(None, namespace_client=, table_id=)`, which describes the table again inside PyLance (`lance/__init__.py:293`). Every scan task then reopens the dataset the same way (`daft_lance/namespace.py:388`, called from `lance_scan.py:45` and `:122`), one more describe per fragment.

**Measurement.** Requests for one `read_lance(...).collect()`:

| Fragments | PyLance alone | Daft, by URI | Daft, by namespace (root layout) | Daft, by namespace (child namespace) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 3 | 5 | 8 | 17 |
| 4 | 6 | 14 | 20 | 35 |
| 16 | 18 | 50 | 68 | 107 |

A scan of F fragments through a namespace makes F+2 `describe_table` calls and F+1 dataset opens. `construct_lance_dataset_handle` alone makes 2 describes: 4 requests in the root layout, 10 in a child namespace, against 2 by URI. A child namespace keeps its tables in a `__manifest` Lance table, so each `describe_table` or `table_exists` costs 2 GETs there instead of 1 LIST. Outputs: [`probe_open_cost.root.main.out`](lance-catalog-audit/probes/probe_open_cost.root.main.out), [`probe_open_cost.child.main.out`](lance-catalog-audit/probes/probe_open_cost.child.main.out).

**Upstream.** Unchanged at `daft-engine/daft-lance` `main` `8a0a19b`: `utils.py:232` and `:265` still describe twice, and `lance_scan.py:46` still reopens through the namespace. Upstream does have both remedies, for other code paths:

- `DatasetOpenContext._open` (`namespace.py:361-369` at `8a0a19b`) reopens by the URI the driver already resolved. Its docstring names this problem: the namespace form "resolves the location with a Python-side `describe_table` on *every* call, which would put one namespace round-trip on every task". It is used for blob, compaction and sink workers, not for scans.
- One shared `lance.Session` per process (commit `01d8127`, upstream PR 86, after the fork point). Measured here with PyLance alone: with a shared session a second open of the same table costs 1 request instead of 2, pinned or latest.

**Bypasses.** `dir` namespace only. A REST namespace makes each describe an HTTP call to the catalog service and is not measured.

### 5. A view gains one fragment per refresh and is never compacted

**Severity: medium.**

**Where.** `_publish_incremental` appends once per refresh (`daft/catalog/__lance.py:358-369`). Nothing compacts. `docs/sql/statements/materialized_view.md:119` lists "table maintenance during a refresh" as unsupported.

**Measurement.** In the 40-round run the view has 41 fragments, and `SELECT * FROM` it costs 26 requests after the first refresh and 260 after the fortieth (+6 per refresh), because a scan opens the dataset once per fragment (finding 4).

**Upstream.** `daft_lance.compact_files` exists in the fork (`_lance.py:784`) and upstream (`_lance.py:1108` at `8a0a19b`). Views are already created with stable row IDs, and with them compaction keeps row IDs (finding 2), so a reader following the view by `delta` is not disturbed.

**Measured with compaction.** The same 40 rounds, with the connector's `compact_files` run on the view after every tenth round, between refreshes ([`probe_history_growth.sql-compact10.main.out`](lance-catalog-audit/probes/probe_history_growth.sql-compact10.main.out), [`.pr19.out`](lance-catalog-audit/probes/probe_history_growth.sql-compact10.pr19.out)). Every refresh after a compaction succeeded on both builds, and the view's rows were right in every round.

| | Round 1 | Round 10 | Round 15 | Round 40 |
| --- | ---: | ---: | ---: | ---: |
| `SELECT * FROM` the view, either build | 26 | 80 | 50 | 80 |
| Pass with one new row, `main` | 148 | 453 | 697 | 2,655 |
| Pass with one new row, PR 19 | 91 | 100 | 95 | 100 |
| `compact_files` on the view | | 28 | | 28 |

So the mechanism exists upstream and is accepted between refreshes today. On `main` it bounds the read of the view and does nothing for the refresh, whose cost is in the checkpoint store (finding 2). With PR 19 it bounds both. What is missing is only that nothing runs it: no statement, no step of the scheduled pass, and no line in the statement reference telling a user to. Compaction running at the same moment as a refresh was not measured; `docs/sql/statements/materialized_view.md` lists table maintenance during a refresh as unsupported.

### 6. Every table method opens the table again, so one statement can see two versions

**Severity: medium** for cost, low for correctness (the skew found is in the safe direction).

**Where.** `LanceTable._dataset()` (`daft/catalog/__lance.py:205`) opens the table on every call of `schema()`, `properties()` and `version()`. `read()` and the writers open it again inside the connector. `src/daft-sql/src/planner.rs:339-364` records `table.version()` and then plans `table.read()`: two opens, the second at whatever is latest by then.

**Measurement.** Requests per statement, one source and three views, child namespace ([`probe_statements.main.out`](lance-catalog-audit/probes/probe_statements.main.out), [`probe_statements.pr15.out`](lance-catalog-audit/probes/probe_statements.pr15.out)):

| Statement | main | PR 15 |
| --- | ---: | ---: |
| `CREATE TABLE AS` | 30 | 30 |
| `SELECT *`, one fragment | 24 | 24 |
| `DESCRIBE` | 10 | 10 |
| `INSERT` one row | 27 to 33 | 25 to 30 |
| `CREATE MATERIALIZED VIEW`, incremental | 82 | 82 |
| Scheduled pass, nothing changed | 100 (11 opens) | 37 (4 opens) |
| Scheduled pass, one new row | 255 (26 opens) | 229 (20 opens) |
| `REFRESH`, incremental, nothing changed | 60 | 55 |
| `REFRESH`, full | 90 | 82 |
| `ALTER MATERIALIZED VIEW ... SET` | 29 | 15 |

A row committed between the planner's two opens is read but not recorded, so the next refresh sees the source as changed and refreshes once more than needed. I found no path where the recorded version is newer than the data read.

PR 15 keeps one handle per table object. That removes the repeated opens in a pass. It leaves a held object able to disagree with itself: after another writer appends a row and adds a column, `version()` and `schema()` answer from the kept handle (version 1, `id`) while `read()` returns the latest (`id, extra`, 2 rows). On main all three agree. [`probe_handle_staleness.main.out`](lance-catalog-audit/probes/probe_handle_staleness.main.out), [`.pr15.out`](lance-catalog-audit/probes/probe_handle_staleness.pr15.out). My review of PR 15, with this and three reporting changes (a view that cannot be planned is `skipped` instead of `failed` until a source moves), is [on the PR](https://github.com/gurdasnijor/Daft/pull/15#pullrequestreview-6553460401).

**Upstream.** Daft's `IcebergTable` keeps the table it loaded in `_inner` and uses that one object for `read()` and `append()` (`daft/catalog/__iceberg.py:261-306` at `origin/main`), so a held object is at one snapshot throughout.

**Bypasses.** The other writer is PyLance in the same process, between calls.

### 7. The Lance path receives 10 of the 21 S3 settings the checkpoint path receives

**Severity: medium.** Consequence shown for timeouts (finding 3); unverified for credentials.

**Where.** `daft/catalog/__lance.py:99-107` converts the planning `IOConfig` once, when the catalog is constructed, with `io_config_to_storage_options` and stores the result as `storage.*` namespace properties. The checkpoint store receives the `IOConfig` itself (`:253`).

**Measurement.** [`probe_config_split.main.out`](lance-catalog-audit/probes/probe_config_split.main.out). Fields that reach Lance: region, endpoint, key id, secret key, session token, `use_ssl`, `verify_ssl`, `connect_timeout_ms`, `anonymous`, `force_virtual_addressing`. Fields with no Lance storage option: `read_timeout_ms`, `num_tries`, `retry_initial_backoff_ms`, `retry_mode`, `max_connections`, `profile_name`, `requester_pays`, `check_hostname_ssl`, `credentials_provider`, `expiry`, `buffer_time`.

Two consequences by reading, neither run here:

- A user who authenticates with a named profile or a credentials provider gives Daft's client working credentials and gives Lance none. Lance then falls back to its own environment lookup.
- Credentials are copied when the catalog object is made. A session token that is refreshed later reaches Daft's client and not the catalog's stored options.

**Upstream.** `io_config_to_storage_options` (`daft/io/object_store_options.py:38-66`) is upstream code, identical at the fork point, and upstream `write_lance` has the same limit. The `storage.*` property prefix is lance-namespace's own convention (`lance/namespace.py:295` in PyLance 15.0.0), not ours. `S3Config.credentials_provider` has no counterpart in the conversion; lance-namespace's answer for refreshed credentials is credential vending by the namespace (`describe_table(vend_credentials=True)`, used by upstream daft-lance `namespace.py:195`), which the `dir` namespace does not do.

**Bypasses.** The probe makes no storage request. Real credential chains cannot be exercised on the local server.

### 8. Incremental views are refused on anything but S3 or a local POSIX directory

**Severity: medium.** By reading; not run.

**Where.** `daft/catalog/__lance.py:243-258`. The checkpoint store is built from the catalog root, so `_checkpoint_store` accepts only a `dir` namespace on `s3://` or a local POSIX path. `gs://`, `az://` and REST namespaces raise "Incremental refresh requires an S3 or local POSIX Lance directory". A catalog whose `storage.*` properties differ from the `IOConfig` is refused with "Configure S3 through default_io_config when attaching an incremental view catalog" (`:246-252`).

**Upstream.** Lance tables work on every store `object_store` supports. The restriction comes only from keeping refresh state in a second store with a second client. If progress is read from the view's own Lance transactions, as decided under finding 2, this restriction and both error messages have no reason to remain. Draft [gurdasnijor/Daft#19](https://github.com/gurdasnijor/Daft/pull/19) removes `_checkpoint_store` and both messages. `_view_lock` still takes a local file lock for every root that is not `s3://`, so `gs://` and `az://` roots are still not expected to work; not run.

### 9. A table lookup checks existence twice

**Severity: low.**

**Where.** `Session::locate_table` asks the catalog `has_table`, then `get_table`; `LanceCatalog._get_table` calls `_has_table` again before returning (`daft/catalog/__lance.py:150-151`).

**Measurement.** 2 `table_exists` calls per lookup in every statement output. Each is 1 LIST in the root layout and 2 GETs in a child namespace.

**Upstream.** The session's `has_table` then `get_table` is upstream's own rule (`src/daft-session/src/session.rs:354-355` at `origin/main`). The second check is ours: upstream `IcebergCatalog._get_table` loads the table directly and maps the not-found error (`daft/catalog/__iceberg.py:234`).

### 10. `CREATE TABLE` cannot pass a creation option to Lance

**Severity: low.** It matters because of finding 2.

**Where.** `LanceCatalog._create_table` raises `NotImplementedError("Lance table properties and partitions are unsupported")` for any property (`daft/catalog/__lance.py:114-122`).

**Upstream.** Daft's pattern for table creation options is `properties` on `create_table`; `PaimonCatalog._create_table` takes `primary_keys` that way (`daft/catalog/__paimon.py:90-97` at `origin/main`). With every table created with stable row IDs (finding 2) no user-facing property is needed for that flag. A view's key column would be declared through the same route if finding 1 is fixed with a Lance primary key.

## Checked and found sound

- **A source table created by LanceDB.** Recast's upload tables are to be declared as LanceDB pydantic models and created by LanceDB. With `lancedb` 0.43.0b18 (Lance 17.0.0-beta.7) creating, appending to, compacting (`optimize()`) and deleting from the source, and Daft on PyLance 15.0.0 reading it, the PR 19 wheel creates an incremental view, picks up each append with a direct `REFRESH` and with a scheduled pass, follows the source through LanceDB's compaction, does not add a source row whose key the view holds, and after a delete in the source refuses with "Source is no longer append-only or its history changed. Use REFRESH MATERIALIZED VIEW ... FULL". LanceDB writes its own primary key as `lance-schema:unenforced-primary-key:position`, which this path does not read. Local disk, a few rows, one process at a time: [`probe_lancedb_source.pr19.out`](lance-catalog-audit/probes/probe_lancedb_source.pr19.out).

- Two concurrent refreshes of a **full** view: Lance refuses the second commit, the view is correct (finding 1, row 4).
- Views chained in one scheduled pass (full over full over source; full over incremental over source) refresh every link in that pass, on main and on PR 15.
- A source dropped and created again at the same version number is detected by its transaction UUID, on main and on PR 15.
- The `storage.*` namespace property prefix is upstream's convention.
- The fork's changes to `src/daft-checkpoint` are 7 lines that add a `Lance` file format. The store's behaviour is upstream's.

## Not verified

- Any real object store, real credentials, a REST namespace, tables larger than a few hundred rows.
- `merge_insert` under two processes on S3 with tables larger than a few rows, where it reads the key column of the whole view.
- The crash window between staging a refresh's files and committing them, on `main`. On PR 19 a test interrupts the commit once and checks that the view and its recorded source version are unchanged and the next refresh adds the rows.
- PR 19 together with PR 15; both edit `daft/catalog/__lance.py`.
- `Dataset::migrate_to_stable_row_ids` on an existing table.
- An endpoint that fails in the middle of a refresh; throttling.
- The cause-by-cause split of the +17 requests per refresh that remain with stable row IDs.
- Whether the `dir` namespace implements lance-namespace's own `create_materialized_view` and `refresh_materialized_view` calls.
- The Ray runner. Incremental views require the native runner.
