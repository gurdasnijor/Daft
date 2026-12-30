# Audit: Lance catalog, incremental refresh and checkpoints

An independent audit of the Lance catalog (`daft/catalog/__lance.py`), the incremental refresh path of SQL materialized views, and the checkpoint code they use, on fork `main` at `b6c62c75b`. Each finding gives the code location, what upstream offers, a measurement and how to repeat it.

**Nothing here is hosted readiness.** Most measurements ran on ms01 against one local SeaweedFS 4.59 S3 server or local disk, with tables of a few rows. Request counts carry over to a real object store. Wall times do not, and every race window measured locally is wider on a real store. On 2026-12-30 the two-process trials, the compaction race, the request trace and the 40-round run were repeated on Cloudflare R2 from ms01; those results are marked R2. They still use tables of a few rows, one machine and no real functions. No REST namespace and no large view was used. Each finding says what its check bypasses.

## Result

**On a real object store the adverse result is time** (finding 11, R2). A `REFRESH` with nothing to do takes 5 s per view, a one-row refresh 9 to 12 s, and the first refresh after a compaction 11 s. A refresh makes its requests one after another at 80 to 100 ms each, and 39 of the 53 requests of an idle refresh are namespace lookups, not reads of the tables. Correctness held in every R2 trial. With the changes measured in finding 11 an idle `REFRESH` is 1.5 to 1.7 s; a one-row refresh is still 4.5 to 5.5 s. Stock Daft reads a small Parquet, Delta Lake or Lance table from the same bucket in 0.6 to 0.85 s, so the time is not Daft's or R2's: it is the number of lookups this catalog and the Lance connector make, one after another.

Two findings blocked relying on incremental views on S3 as they were on `b6c62c75b`:

1. **Two processes refreshing one incremental view duplicate its rows, and both report success** (finding 1). 10 of 10 trials, four copies of every new row.
2. **The cost of an incremental refresh grows with every refresh**, quadratically when the source was created by this catalog (finding 2). 148 requests for the first one-row refresh, 2,643 for the fortieth.

A third is an error path that hangs: when the S3 endpoint accepts connections and does not answer, or drops packets, every statement including a scheduled pass was still waiting when it was killed after 10 minutes (finding 3).

The rest are cost and consistency findings with an upstream mechanism available for each.

**Status.** Findings 1 and 2 are fixed by [gurdasnijor/Daft#19](https://github.com/gurdasnijor/Daft/pull/19), merged into `main` at `8dd684b2b` on the captain's instruction, and measured below under each finding on the same local server and, for two processes and for growth, on R2. It also removes the checkpoint-store cause of finding 8. Findings 3 to 7 and 9 to 11 are open. A refresh that reads a view between the two commits of a compaction failed once with a misleading error (finding 5), in 5 of 48 R2 trials for a view stacked on the compacted one; [gurdasnijor/Daft#23](https://github.com/gurdasnijor/Daft/pull/23) fixes it, showed no failure in 36 R2 trials run next to `main`'s, and is merged into `main` at `6782f30c4`. For finding 11, PR 15 and two drafts, [gurdasnijor/Daft#26](https://github.com/gurdasnijor/Daft/pull/26) and [gurdasnijor/daft-lance#6](https://github.com/gurdasnijor/daft-lance/pull/6), take an idle `REFRESH` from 53 requests to 15 and from 5.4 s to 1.6 s on R2, and a refresh that moves one row from 8.7 s to 6.5 s. PR 15 was merged into `main` at `77c60d39c` by its owner after these measurements; the two drafts are not merged. On `main` at `77c60d39c` a one-row refresh is 6.7 to 8.0 s on R2; with PR 26, the connector synced with upstream (draft [gurdasnijor/daft-lance#7](https://github.com/gurdasnijor/daft-lance/pull/7)) and connector PR 6 it is 4.5 to 5.5 s. `main` from `77c60d39c` has a regression these probes did not catch, a pass over two views of one source failing on a shared handle, with its fix in draft [gurdasnijor/Daft#29](https://github.com/gurdasnijor/Daft/pull/29); see finding 11. A proposal to drop `incremental_key` is in the [design note](lance-catalog-audit/design-note-no-incremental-key.md).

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
| 11 | A refresh with nothing to do makes 53 requests, 39 of them namespace lookups, and takes 5 s on R2 | High |

## What was tested

| | |
| --- | --- |
| Daft fork | `main` `b6c62c75b` (current `main` `09708a8b1` differs only in CI files and the README), Depot CI wheel `0.7.26+sql.1798587811.gb6c62c75b3`, Python sources from this worktree |
| PR 15 | [gurdasnijor/Daft#15](https://github.com/gurdasnijor/Daft/pull/15), Depot CI wheel `0.7.26+sql.1798589747.gcc74d6a6d2` (code at `651647c55`) |
| PR 19 | [gurdasnijor/Daft#19](https://github.com/gurdasnijor/Daft/pull/19), Depot CI wheel `0.7.26+pr` built from `732774cfc`, the merge of its head `68a7f993c` into `main` `b34461199`. `main` `8dd684b2b` is the same merge of the same two commits. |
| `main` after the fix | `8dd684b2b`, published wheel `0.7.26+sql.1798594267.g8dd684b2b1` from the Depot package index |
| PR 15, rebased | [gurdasnijor/Daft#15](https://github.com/gurdasnijor/Daft/pull/15) at `133d68eda`, Depot CI wheel built from `f0008da77`, its merge into `main` `8dd684b2b` |
| PR 15, with the version check before planning | [gurdasnijor/Daft#15](https://github.com/gurdasnijor/Daft/pull/15) at `905ed30b0`, Depot CI wheel built from `c40bb9f0c`, its merge into `main` `2d446a606` (`main` `8dd684b2b` plus CI and README changes) |
| PR 23 | [gurdasnijor/Daft#23](https://github.com/gurdasnijor/Daft/pull/23), Depot CI wheel built from `01c722e03`, its merge into `main`. Merged afterwards as `6782f30c4`; that build's published wheel was not run here. |
| PR 26, connector PR 6 | [gurdasnijor/Daft#26](https://github.com/gurdasnijor/Daft/pull/26) at `82b117d0e` and [gurdasnijor/daft-lance#6](https://github.com/gurdasnijor/daft-lance/pull/6) at `e120310`. No CI wheel: the PR 15 wheel above with PR 26's `daft/catalog/__lance.py` copied over it, and the connector branch on `PYTHONPATH` |
| `main` with PR 15 and PR 23 | `77c60d39c`, Depot CI release wheel `0.7.26+sql.1798601349.g77c60d39cd` from that push's build artifacts |
| Connector PR 7 | [gurdasnijor/daft-lance#7](https://github.com/gurdasnijor/daft-lance/pull/7) at `61c55a1`, upstream `8a0a19b` merged into fork `main` `0600d19`; with PR 6 merged on top for the `sync6` runs |
| Stock | PyPI `daft` 0.7.26, `daft-lance` 0.6.0, `deltalake` 1.7.0, PyLance 15.0.0, for the read-path comparison in finding 11 |
| Connector | `gurdasnijor/daft-lance` `732e89b` (the pinned `eefc4ab` plus CI and README changes only). The refresh trace, the PR 23 races and every R2 run used fork `main` `0600d19`, which adds blob columns. The first line of each output names the checkout: `daft-lance` is `732e89b`, `daft-lance-main` is `0600d19`. |
| Libraries | PyLance 15.0.0, lance-namespace 0.13.0, PyArrow 25.0.1 |
| Upstream Daft | fork point `50b3f1208` (2026-09-11) and `origin/main` `865feff8c` (2026-11-08). Each reference says which. |
| Upstream connector | `daft-engine/daft-lance` fork point `3283583` (2026-10-08) and `main` `8a0a19b` (2026-12-15) |
| Storage | SeaweedFS 4.59 `weed mini` on 127.0.0.1, or local disk where stated. R2: one Cloudflare R2 bucket, reached from ms01 over the public endpoint, under a prefix made for these runs and deleted afterwards |
| Runner | native |

Requests are counted by the server (`SeaweedFS_s3_request_total` for the test bucket), not by the client. Dataset opens are counted by wrapping `lance.LanceDataset.__init__`, namespace calls by wrapping the namespace client. See [`probes/audit_lib.py`](lance-catalog-audit/probes/audit_lib.py).

To repeat any probe, start an S3-compatible server, then:

```bash
export AUDIT_S3_ENDPOINT=http://127.0.0.1:<port> AUDIT_S3_METRICS=http://127.0.0.1:<metrics-port>/metrics AUDIT_S3_BUCKET=<bucket>
export DAFT_RUNNER=native PYTHONPATH=<daft-lance checkout>
python docs/sql/lance-catalog-audit/probes/<probe>.py [arguments]
```

Outputs are next to the probes, named `<probe>.<arguments>.<build>.out`. `main` is the main wheel, `pr15` the PR 15 wheel, `pr19` the PR 19 wheel, `pr15b` the rebased PR 15 wheel, `pr15c` PR 15 at `905ed30b0`, `pr23` the PR 23 wheel, `pr26-overlay` and `pr26-overlay-connector6` the two overlays in the table above, `stock` the PyPI packages. A probe that names no build ran PyLance alone.

`*.r2.out` files ran on R2 with `main`'s published wheel unless the name says otherwise. R2 has no request counter that can be read per prefix, so every request count in those files prints 0 and only the results and wall times are measurements. The account and bucket names are replaced in them. To repeat one, set `AUDIT_S3_ENDPOINT`, `AUDIT_S3_BUCKET`, `AUDIT_S3_PREFIX`, `AUDIT_S3_REGION=auto`, `AUDIT_S3_METRICS=none`, and `AUDIT_S3_KEY_VAR` and `AUDIT_S3_SECRET_VAR` to the names of the environment variables that hold the credentials.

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

**What `merge_insert` costs.** PyLance alone on the S3 server, one row published per round into a growing table ([`probe_merge_insert_cost.out`](lance-catalog-audit/probes/probe_merge_insert_cost.out)): a plain append is 6 requests at round 1 and at round 40. `merge_insert` on the primary key is 7 at round 1 and 46 at round 40, one more GET per fragment the table holds, because it reads the key column of every fragment. With the table compacted every 10 rounds it stays at 16 or below. A BTREE index on the key made no difference at this size; at millions of rows it does (finding 5).

**What the primary key does not cover.** Lance refuses the second commit only when both add the same key ([`probe_merge_insert_races.out`](lance-catalog-audit/probes/probe_merge_insert_races.out), PyLance alone, local disk). Two `merge_insert` commits from the same version that add different keys, or of which one adds nothing, both commit, with `max_retries=0` as with the default. For a refresh this means: a refresher with no rows to add does not conflict with another, and when the one that read the older source version commits last, the view records the older version. The next refresh evaluates the source rows between the two versions again and adds none of them twice. A full replacement after a concurrent `merge_insert` is refused at `max_retries=0` and replaces the table at the default; a `merge_insert` after a concurrent replacement is refused either way.

**Fix: [gurdasnijor/Daft#19](https://github.com/gurdasnijor/Daft/pull/19), merged.** The view's `incremental_key` column is declared as its Lance primary key and a refresh publishes with `merge_insert`, its rows and its new source version in one commit. Same probe, same server, PR 19 wheel:

| Each writer runs | View | Trials with wrong rows | What the writers reported |
| --- | --- | --- | --- |
| `REFRESH MATERIALIZED VIEW v` | incremental | **0 of 10** | one `ok`, one "Concurrent refresh changed the view. Replan the refresh" |
| scheduled pass | incremental | **0 of 10** | one `refreshed`, one `failed` with the same message |
| `REFRESH MATERIALIZED VIEW v` | full | 0 of 10 | one `ok`, one `CommitConflictError` |

Outputs: [`probe_two_writers.refresh.pr19.out`](lance-catalog-audit/probes/probe_two_writers.refresh.pr19.out), [`.pass.pr19.out`](lance-catalog-audit/probes/probe_two_writers.pass.pr19.out), [`.full.pr19.out`](lance-catalog-audit/probes/probe_two_writers.full.pr19.out). The fix changes what `incremental_key` means: it must be a non-null column of the view, and a later source row whose key the view holds is evaluated and then not added. The key is not otherwise enforced: creating the view and `REFRESH ... FULL` store every row the query yields, duplicates included, and two rows with the same new key in one refresh are both added.

**On R2.** The same probe with `main`'s published wheel, 10 trials each ([`probe_two_writers.refresh.r2.out`](lance-catalog-audit/probes/probe_two_writers.refresh.r2.out), [`.pass.r2.out`](lance-catalog-audit/probes/probe_two_writers.pass.r2.out)): 0 of 10 trials with wrong rows for `REFRESH` and 0 of 10 for the scheduled pass, one loser per trial with the same message. Each writer took 8.8 to 12.9 s for `REFRESH` (median 9.7 s) and 10.1 to 13.7 s for the pass (median 10.9 s) to refresh one row, against 0.3 s on the local server. Both writers evaluate the row before one is refused, so a view whose functions cost money pays for the loser's calls.

LanceDB's own materialized view refresh (commit `738d02a`, `rust/lancedb/src/materialized_view/refresh.rs`) uses the same Lance conflict check with one constant key per view in the commit's inserted-rows filter, which needs no key column in the data. PyLance 15.0.0 documents that filter as read-only (`lance.InsertedRowsFilter` has no constructor), but its binding reads the filter's attributes from any object it is given. Measured that way with PyLance alone ([`probe_refresh_token.out`](lance-catalog-audit/probes/probe_refresh_token.out)): any two such commits from one view version conflict, whatever rows either adds, and one costs 8 requests at 1 and at 40 view fragments, against 7 and 46 for the keyed `merge_insert`. Whether to build on an undocumented path is a decision; it is set out in the [design note on dropping `incremental_key`](lance-catalog-audit/design-note-no-incremental-key.md).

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

**On R2 after the fix.** The same 40 rounds with `main`'s published wheel ([`probe_history_growth.sql.r2.out`](lance-catalog-audit/probes/probe_history_growth.sql.r2.out)). Wall seconds, each statement timed once per round in one warm session:

| | Round 1 | Round 10 | Round 20 | Round 40 |
| --- | ---: | ---: | ---: | ---: |
| Pass with one new row | 10.4 | 10.7 | 12.2 | 11.4 |
| Pass with nothing new | 6.3 | 6.7 | 7.0 | 7.1 |
| `SELECT * FROM` the view | 2.2 | 2.8 | 3.8 | 5.7 |
| `INSERT` of one row into the source | 4.6 | 4.4 | 4.6 | 4.3 |

The refresh no longer grows; it is slow from the first round (finding 11). The read of the view grows with its fragments (finding 5). A new process that attaches the catalog and runs one scheduled pass was timed three times before round 1 and three times after round 40 ([`probe_fresh_process.new.r2.out`](lance-catalog-audit/probes/probe_fresh_process.new.r2.out), [`.round40.r2.out`](lance-catalog-audit/probes/probe_fresh_process.round40.r2.out)): the import takes 0.8 s and the attach 0.3 s in every trial; the pass with nothing new 6.2, 6.5 and 8.0 s before and 6.8, 7.3 and 7.2 s after; the pass with one new row 10.3, 11.2 and 11.2 s before and 11.1, 10.3 and 13.0 s after. The slowest process took 14.4 s from start to exit.

**Bypasses.** One-row refreshes. The request counts are from a local server and their shape does not depend on the server. The R2 times are one bucket from one machine, one timing per cell, with nothing else using the tables.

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

So the mechanism exists upstream and is accepted between refreshes today. On `main` it bounds the read of the view and does nothing for the refresh, whose cost is in the checkpoint store (finding 2). With PR 19 it bounds both. What is missing is only that nothing runs it: no statement, no step of the scheduled pass, and no line in the statement reference telling a user to. Who runs it is the captain's decision; no feature, statement or setting is proposed here.

**Compaction while a refresh runs.** `src`, an incremental view `v` on it and an incremental view `w` on `v`. Each trial adds a source row and starts two processes: one refreshes, the other runs `compact_files` on `v` a set delay later. In `view` mode the refresh is of `v`, the table being compacted. In `stacked` mode it is of `w`, whose source is being compacted. After both finish the probe checks the rows of `v` and `w`, refreshes both once more with nothing else running, and checks again ([`probe_compaction_race.py`](lance-catalog-audit/probes/probe_compaction_race.py)).

| Store, build | Mode | Trials | Rows lost or duplicated | Refresh failed | Compaction failed | Needed more than one refresh afterwards |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Local, `main` | view | 48 | 0 | **2** | 0 | 0 |
| Local, `main` | stacked | 12 | 0 | 0 | 0 | 0 |
| Local, PR 23 | view | 36 | 0 | 0 | 0 | 0 |
| Local, PR 23 | stacked | 12 | 0 | 0 | 0 | 0 |
| R2, `main` | view | 22 | 0 | 0 | 0 | 0 |
| R2, `main` | stacked | 12 | 0 | **1** | 0 | 0 |
| R2, `main`, next to PR 23 | stacked, compaction 0 to 1.5 s after the refresh | 12 | 0 | **1** | 0 | 0 |
| R2, PR 23, next to `main` | stacked, same delays | 12 | 0 | 0 | 0 | 0 |
| R2, `main`, next to PR 23 | stacked, compaction starting with the refresh | 24 | 0 | **3** | 0 | 0 |
| R2, PR 23, next to `main` | stacked, same | 24 | 0 | 0 | 0 | 0 |

Outputs: local [`probe_compaction_race.view.main.out`](lance-catalog-audit/probes/probe_compaction_race.view.main.out), [`.view36.main.out`](lance-catalog-audit/probes/probe_compaction_race.view36.main.out), [`.stacked.main.out`](lance-catalog-audit/probes/probe_compaction_race.stacked.main.out), [`.view.pr23.out`](lance-catalog-audit/probes/probe_compaction_race.view.pr23.out), [`.stacked.pr23.out`](lance-catalog-audit/probes/probe_compaction_race.stacked.pr23.out); R2 [`.view.r2.out`](lance-catalog-audit/probes/probe_compaction_race.view.r2.out), [`.view-short-delays.r2.out`](lance-catalog-audit/probes/probe_compaction_race.view-short-delays.r2.out), [`.stacked.r2.out`](lance-catalog-audit/probes/probe_compaction_race.stacked.r2.out), the side-by-side runs [`.stacked-early.main.r2.out`](lance-catalog-audit/probes/probe_compaction_race.stacked-early.main.r2.out), [`.stacked-early.pr23.r2.out`](lance-catalog-audit/probes/probe_compaction_race.stacked-early.pr23.r2.out), [`.stacked-delay0-a.main.r2.out`](lance-catalog-audit/probes/probe_compaction_race.stacked-delay0-a.main.r2.out), [`.stacked-delay0-b.main.r2.out`](lance-catalog-audit/probes/probe_compaction_race.stacked-delay0-b.main.r2.out), [`.stacked-delay0-a.pr23.r2.out`](lance-catalog-audit/probes/probe_compaction_race.stacked-delay0-a.pr23.r2.out), [`.stacked-delay0-b.pr23.r2.out`](lance-catalog-audit/probes/probe_compaction_race.stacked-delay0-b.pr23.r2.out).

On the local server a refresh takes 0.3 s and the compaction starts 0 to 0.3 s after it. On R2 a refresh took 9.3 to 12.7 s and a compaction 3 s. In 12 R2 trials the compaction started 0 to 10 s after the refresh, so that it finished before the refresh's commit, around it, and after it. In the other 10 it started within 0.3 s and always finished first; that run was stopped by me after trial 10, when I edited the probe while it was running.

Nobody loses in the usual case. Lance rebases the refresh's insert over the compaction and the compaction's rewrite over the insert, so both commit, in either order, and no row was lost or duplicated in any trial on either store.

The two failures on `main` are refreshes of `v` that ended with "View changed outside incremental refresh, cannot determine progress" (trial 9 of [`probe_compaction_race.view.main.out`](lance-catalog-audit/probes/probe_compaction_race.view.main.out) and one trial of the 36). A compaction commits twice, first a reservation of fragment IDs and then the rewrite, and that refresh opened the view between the two. The catalog accepted a reservation as harmless only when the rewrite was already the next version, so it took the reservation for a write from outside. The error is wrong, nothing was written, and the refresh after it succeeded both times. The same window exists for a view stacked on the compacted table, and there the error is worse. On R2, in trial 1 of the stacked run, the compaction of `v` started with the refresh of `w` and that refresh failed with "Source is no longer append-only or its history changed. Use REFRESH MATERIALIZED VIEW ... FULL". Nothing had been deleted or overwritten, no row was lost, and a plain refresh afterwards worked; a user who follows the message pays for a full rebuild. The local server never showed this in 24 stacked trials: a compaction takes milliseconds there and about 3 s on R2. [gurdasnijor/Daft#23](https://github.com/gurdasnijor/Daft/pull/23) accepts a reservation that leaves the fragments and the schema as they were. Its test opens the table at the reservation and fails on `main`'s wheel; on PR 23's wheel the test passes and 36 local trials of the race show no failure.

**PR 23 on R2.** The stacked race was then run with `main`'s wheel and PR 23's wheel side by side, in the same minutes against the same bucket, each with its own tables. Every failure on `main` came when the compaction started at the same moment as the refresh: 4 of the 28 side-by-side trials with that timing (1 of 4 in the first pair of runs, 3 of 24 in two more pairs run only at that timing), each with the "no longer append-only" error, and none of the 8 trials with the compaction 0.3 to 1.5 s later. PR 23's wheel failed in 0 of the same 28 and 0 of the 8. If PR 23 changed nothing, 28 clean trials at `main`'s rate would happen about once in 70 runs. Over all R2 stacked trials `main` failed 5 of 48 and PR 23 0 of 36; no trial on either lost or duplicated a row or needed more than one plain refresh afterwards. PR 23 was merged into `main` at `6782f30c4` on that evidence. The window cannot be held open on a real store to make this deterministic: PyLance's three-step compaction (`Compaction.plan`, `task.execute`, `Compaction.commit`) makes both the reservation and the rewrite inside `Compaction.commit`, so the deterministic evidence is PR 23's test and the real-store evidence is the race.

A note on two outputs: in the two 12-trial local `main` outputs the compaction worker's times are counted from its own start, not from the refresh's; the probe was corrected afterwards.

**The first refresh after a compaction is not idle.** A compaction moves a table's version by two and adds no rows. A view above it sees a new source version, reads the source's history and its changes, finds no rows, and commits an empty refresh to record the new version. If the view itself was compacted it also reads back over its own compaction commits to find its last refresh, twice. That is 115 requests against 53 for an idle refresh, and 11.7 s against 5.4 s on R2; the second refresh after is back to 53 (finding 11 has the trace). The empty commit moves the view's version, so a view stacked on it does the same once. Any source commit that adds no rows does this, not only maintenance: the Recast agent reports that a LanceDB `merge_insert` whose rows are all already present still commits a version, so every view above that table is due once after each such upload, about 8 s per view on R2 by their timing. That case was not measured here.

**What grows in a keyed `merge_insert`: both the key column and the fragment count.** PyLance alone, one row published into a table with a declared primary key ([`probe_merge_insert_size.out`](lance-catalog-audit/probes/probe_merge_insert_size.out)):

| Rows in the view | Fragments | Index on the key | Requests | KiB read from the server |
| ---: | ---: | --- | ---: | ---: |
| 1,000 | 1 | none | 7 | 2 |
| 100,000 | 1 | none | 9 | 259 |
| 1,000,000 | 1 | none | 9 | 2,398 |
| 4,000,000 | 1 | none | 9 | 10,373 |
| 1,000,000 | 10 | none | 36 | 2,983 |
| 1,000,000 | 40 | none | 46 | 2,417 |
| 4,000,000 | 40 | none | 126 | 12,909 |
| 4,000,000 | 1 | BTREE | 7 | 9 |
| 4,000,000 | 40 | BTREE | 7 | 13 |

A plain append is 6 requests and 33 to 38 KiB in every row of that table. Without an index the merge reads the whole key column, about 2.4 KiB per thousand keys here, and makes one to three requests per fragment. Compaction removes the second and not the first. Lance's scalar index on the key removes both for the rows it covers. Rows added after the index was built are not covered until the index is updated, which was not measured. The constant-key commit in the [design note](lance-catalog-audit/design-note-no-incremental-key.md) reads nothing from the view.

**Bypasses.** Views of a handful of rows, where a compaction takes less time than a refresh. Two processes. On R2 five stacked trials on `main` landed a refresh's read of its source between the compaction's two commits; no view-mode trial is known to have, and view mode was not run on R2 with PR 23's code.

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

**PR 15 after the fix.** PR 15 was rebased onto `main` `8dd684b2b` at `133d68eda`. With the checkpoint store gone from the refresh path it still removes requests, nearly all of them from the scheduled pass ([`probe_statements.pr15b.out`](lance-catalog-audit/probes/probe_statements.pr15b.out), [`probe_history_growth.sql.pr15b.out`](lance-catalog-audit/probes/probe_history_growth.sql.pr15b.out), [`probe_two_writers.refresh.pr15b.out`](lance-catalog-audit/probes/probe_two_writers.refresh.pr15b.out), [`.pass.pr15b.out`](lance-catalog-audit/probes/probe_two_writers.pass.pr15b.out); `main` columns from the `.pr19.out` files):

| | main `8dd684b2b` | PR 15 rebased |
| --- | ---: | ---: |
| Scheduled pass, nothing changed, 4-table catalog | 96 | 37 |
| Scheduled pass, one new row, 4-table catalog | 179 | 155 |
| `REFRESH`, incremental, nothing changed | 53 | 48 |
| `REFRESH`, full | 109 | 102 |
| `ALTER MATERIALIZED VIEW ... SET` | 29 | 15 |
| `INSERT` one row | 27 to 33 | 25 to 30 |
| One view, 40 rounds: pass with one new row, round 1 and round 40 | 91 and 130 | 75 and 114 |
| One view, 40 rounds: pass with nothing new | 61 | 21 |
| Two processes, `REFRESH` and scheduled pass, 10 trials each | 0 wrong | 0 wrong |

Its `_publish_incremental` reads the view once through the held handle before the definition check and stages and commits from that read, so the commit still starts from the version that was checked. After a refused commit the handle stays at the old version until a new table object is made. Finding 11 shows where PR 15's saving comes from and what it leaves.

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

**Measurement.** 2 `table_exists` calls per lookup in every statement output. Each is 1 LIST in the root layout and 2 GETs in a child namespace that holds one table, 3 requests once it holds two or more. On R2 one call takes 0.17 to 0.28 s, and an idle `REFRESH` of one view makes five of them, three from the catalog's second check (finding 11).

**Upstream.** The session's `has_table` then `get_table` is upstream's own rule (`src/daft-session/src/session.rs:354-355` at `origin/main`). The second check is ours: upstream `IcebergCatalog._get_table` loads the table directly and maps the not-found error (`daft/catalog/__iceberg.py:234`).

### 10. `CREATE TABLE` cannot pass a creation option to Lance

**Severity: low.** It matters because of finding 2.

**Where.** `LanceCatalog._create_table` raises `NotImplementedError("Lance table properties and partitions are unsupported")` for any property (`daft/catalog/__lance.py:114-122`).

**Upstream.** Daft's pattern for table creation options is `properties` on `create_table`; `PaimonCatalog._create_table` takes `primary_keys` that way (`daft/catalog/__paimon.py:90-97` at `origin/main`). With every table created with stable row IDs (finding 2) no user-facing property is needed for that flag. A view's key column would be declared through the same route if finding 1 is fixed with a Lance primary key.

### 11. A refresh with nothing to do makes 53 requests, 39 of them namespace lookups, and takes 5 s on R2

**Severity: high.** Correct, and slow enough that a user of a real object store sees every statement on a view take seconds. Measured on `main` `8dd684b2b`, after the fix for findings 1 and 2.

**Measurement.** `src`, an incremental view `clips` on it and an incremental view `tags` on `clips`, in a child namespace, a handful of rows. Each statement runs in one session with every Lance dataset open, version checkout, transaction read, namespace call, staged merge and commit traced: the catalog line that made it, the requests the server received while it ran, and its wall time ([`probe_refresh_trace.py`](lance-catalog-audit/probes/probe_refresh_trace.py)). Requests are from the local server, wall times from R2. Local: [`probe_refresh_trace.main.out`](lance-catalog-audit/probes/probe_refresh_trace.main.out), [`.pr15b.out`](lance-catalog-audit/probes/probe_refresh_trace.pr15b.out). R2: [`probe_refresh_trace.main.r2.out`](lance-catalog-audit/probes/probe_refresh_trace.main.r2.out), [`.pr15b.r2.out`](lance-catalog-audit/probes/probe_refresh_trace.pr15b.r2.out).

| Statement | Requests, main | Requests, PR 15 at `133d68eda` | Requests, PR 15 at `905ed30b0` | R2 wall, main | R2 wall, PR 15 at `133d68eda` |
| --- | ---: | ---: | ---: | ---: | ---: |
| `REFRESH` one view, nothing new | 53 | 48 | 21 | **5.4 s** | 5.0 s |
| `REFRESH` one view, one new row | 83 | 75 | 75 | **8.7 s** | 8.2 s |
| `REFRESH` one view, nothing new, first after compacting it and its source | 115 | 104 | 104 | **11.7 s** | 10.3 s |
| Same, second after | 53 | 48 | 21 | 5.2 s | 4.6 s |
| `ALTER MATERIALIZED VIEW ... SET` on two views | 62 | 34 | 34 | 6.7 s | 4.1 s |
| Scheduled pass, due views only (the default), two views, nothing new | 114 | 34 | 34 | **10.8 s** | 3.6 s |
| Scheduled pass, default, one new row through both views | 173 | 140 | 140 | **18.6 s** | 16.3 s |
| Pass with `due_only=False`, two views, nothing new | 114 | 88 | 34 | 11.1 s | 9.0 s |
| Pass with `due_only=False` after an `ALTER` of the lower view | 151 | 122 | 95 | 14.9 s | 12.4 s |
| `compact_files` on a table of 4 fragments | 21 | 21 | 21 | 2.4 s | 2.4 s |

PR 15 was changed after those two columns were measured. At `905ed30b0` a direct `REFRESH` of an incremental view compares the source's version with the recorded one before it plans anything, as the default scheduled pass already did. The third column is that build (Depot CI wheel built from `c40bb9f0c`, the merge of `905ed30b0` into `main` `2d446a606`), on the local server: [`probe_refresh_trace.pr15c.out`](lance-catalog-audit/probes/probe_refresh_trace.pr15c.out). An idle `REFRESH` is 21 requests there: two `table_exists` on the view, one on the source, one describe, one open and one transaction read on each. A refresh that has rows to move, and the first one after a compaction, cost what they did before. The view's rows were right at the end of the run.

Every request of every statement is inside a traced call: on R2, 5.40 of the 5.42 s of the idle `REFRESH` is spent in the calls below and 0.02 s outside them. The requests are made one after another.

**Where the 53 requests of an idle `REFRESH` go.**

| What | Calls | Requests | R2 wall |
| --- | ---: | ---: | ---: |
| Namespace `table_exists`, 3 requests each | 5: view 2, source 3 | 15 | 1.45 s |
| Namespace `describe_table`, 3 requests each | 8: view 2, source 6 | 24 | 2.14 s |
| Dataset opens, 2 requests each | 6: view 2, source 4 | 12 | 1.64 s |
| Transaction reads | 2: one each | 2 | 0.16 s |

| Made by | Requests |
| --- | ---: |
| Session `has_table`, once per table (upstream's rule, finding 9) | 6 |
| The catalog's own second existence check in `_get_table` (finding 9); the source is looked up three times in the statement | 9 |
| View `properties()`: describe, open, one transaction read | 6 |
| View `schema()`: describe, open | 5 |
| Source `version()`: describe, open | 5 |
| `read_lance` on the source, called twice, each two describes and an open (finding 4) | 16 |
| `_incremental_scan`: describe, open, one transaction read | 6 |

So the statement plans the view's whole query, 27 requests for the two `read_lance` calls, `schema()` and `_incremental_scan`, before it compares the source version it recorded with the current one and stops. Knowing that nothing changed needs the view's last commit and the source's current version: two namespace lookups, two opens and one transaction read, 11 requests.

**Unit costs on R2**, PyLance and lance-namespace alone, median of 9 after the first call ([`probe_open_latency.r2.out`](lance-catalog-audit/probes/probe_open_latency.r2.out), local counts in [`probe_open_latency.out`](lance-catalog-audit/probes/probe_open_latency.out)):

| Operation | Requests | R2 wall |
| --- | ---: | ---: |
| `read_transaction` of the latest version, on a held handle | 1 | 0.08 s |
| `checkout_latest` on a held handle | 1 | 0.08 s |
| `read_transaction` of an older version | 2 | 0.16 s |
| Namespace `table_exists` or `describe_table`, child namespace | 2 with one table in it, 3 with two to twelve | 0.17 to 0.28 s |
| Open by URI | 2 | 0.26 s |
| Open by URI with one shared `lance.Session` | 1 | 0.16 s |
| Open through the namespace, as `LanceTable._dataset` does | 4 to 5 | 0.42 s and more |

A request costs about 80 ms there. A lookup in a child namespace reads the namespace's `__manifest` table each time, which is why it costs more than opening the table it finds.

**Is this Daft, or this fork?** The same 1,000 rows per file written as Parquet files, a Delta Lake table and a Lance table, read whole by each library alone and through Daft ([`probe_stock_read_paths.py`](lance-catalog-audit/probes/probe_stock_read_paths.py)). "Stock" is what PyPI serves, with none of the fork's code: `daft` 0.7.26, `daft-lance` 0.6.0, `deltalake` 1.7.0, PyLance 15.0.0. Requests are from the local server; R2 walls are the median of five reads after the first, in one process.

| Read | Requests, 1 file | Requests, 4 files | R2 wall, 1 file | R2 wall, 4 files |
| --- | ---: | ---: | ---: | ---: |
| Parquet, PyArrow alone | 5 | 20 | 0.46 s | 2.14 s |
| Parquet, stock `daft.read_parquet` | 6 | 18 | 0.75 s | 0.84 s |
| Delta Lake, `deltalake` alone | 6 | 18 | 0.59 s | 0.73 s |
| Delta Lake, stock `daft.read_deltalake` | 7 | 22 | 0.74 s | 0.83 s |
| Lance by URI, PyLance alone | 3 | 6 | 0.36 s | 0.50 s |
| Lance by URI, stock `daft_lance.read_lance` | 5 | 14 | 0.59 s | 0.63 s |
| Lance in a child namespace, PyLance alone | 5.2 | 8 | 0.54 s | 0.56 s |
| Lance in a child namespace, stock `daft_lance.read_lance` | 11.5 | 26.5 | **1.21 s** | **1.19 s** |
| Fork catalog on `main`, `SELECT * FROM t` | 15.2 | 30.2 | **1.62 s** | **1.59 s** |
| Fork catalog on `main`, `catalog.get_table('t').read()` | 13 | 28 | 1.39 s | 1.46 s |

Three things follow.

- Stock Daft reads Parquet, Delta Lake and Lance by URI from R2 in 0.6 to 0.85 s and within a few requests of the library underneath. Nothing about Daft or R2 makes a small read take seconds.
- The stock connector reading a Lance table through a namespace takes twice as long as the same table by URI, 1.2 s against 0.6 s, with none of the fork's code involved: the child namespace lookup is three requests and the connector makes it twice per read and once more per fragment (finding 4). The fork's catalog adds 0.2 to 0.4 s to that, the session's existence check and the catalog's own lookup (finding 9).
- A plain read through the fork's catalog is therefore about twice a stock Parquet read. An idle `REFRESH` on `main` was seven times one, 5.4 s, and that statement is the fork's own code: it is the 53 requests above, and the changes below bring it to 21 and then 15.

Fork rows used `main`'s published wheel with the connector at fork `main` `0600d19`; the fork's and the stock connector's rows for the same read agree, so the namespace cost is upstream's. Local outputs: [`.1.stock.out`](lance-catalog-audit/probes/probe_stock_read_paths.1.stock.out), [`.1.main.out`](lance-catalog-audit/probes/probe_stock_read_paths.1.main.out), [`.4.stock.out`](lance-catalog-audit/probes/probe_stock_read_paths.4.stock.out), [`.4.main.out`](lance-catalog-audit/probes/probe_stock_read_paths.4.main.out). R2: [`.1.stock.r2.out`](lance-catalog-audit/probes/probe_stock_read_paths.1.stock.r2.out), [`.1.main.r2.out`](lance-catalog-audit/probes/probe_stock_read_paths.1.main.r2.out), [`.4.stock.r2.out`](lance-catalog-audit/probes/probe_stock_read_paths.4.stock.r2.out), [`.4.main.r2.out`](lance-catalog-audit/probes/probe_stock_read_paths.4.main.r2.out). The four-file R2 runs ran while four compaction-race processes used the same bucket from the same machine; the one-file runs had it to themselves. Files of 1,000 rows, so this compares lookups and opens and says nothing about scan throughput.

**What PR 15 removes.** One describe and one open from a direct `REFRESH` (the view's `schema()`), 5 requests of 53. Its gain is in the scheduled pass: on `main` a default pass plans every view and then reports it skipped; PR 15 decides from the versions first, 114 requests to 34 and 10.8 s to 3.6 s for two idle views. At `133d68eda` PR 15 did not shorten an idle `REFRESH`; from `905ed30b0` it does, 53 requests to 21. Neither build shortens a refresh that has rows.

**What is left after PR 15, and two changes that remove part of it.** [PR 26](https://github.com/gurdasnijor/Daft/pull/26) (draft, stacked on PR 15) makes `LanceCatalog._get_table` describe the table once, keep the answer on the table and open the dataset from it with `lance.LanceDataset(location, namespace_client=, table_id=)`, which is what PyLance's `lance.dataset` does after its own describe. The describe replaces the catalog's second existence check, so a table that is fetched costs one lookup and one open. [daft-lance PR 6](https://github.com/gurdasnijor/daft-lance/pull/6) (draft) makes `read_lance_changes` resolve the source once and open its two pinned versions from that answer through the connector's own `DatasetOpenContext`; it touches only the fork's `lance_delta.py`. Requests on the local server, same probe:

| Statement | PR 15 at `905ed30b0` | with PR 26 | with PR 26 and connector PR 6 |
| --- | ---: | ---: | ---: |
| `REFRESH` one view, nothing new | 21 | 15 | 15 |
| `REFRESH` one view, one new row | 75 | 66 | 57 |
| `REFRESH` one view, nothing new, first after compacting it and its source | 104 | 95 | 86 |
| Same, second after | 21 | 15 | 15 |
| `ALTER MATERIALIZED VIEW ... SET` on two views | 34 | 28 | 28 |
| Scheduled pass, default, two views, nothing new | 34 | 25 | 25 |
| Scheduled pass, default, one new row through both views | 140 | 125 | 107 |
| Pass with `due_only=False`, two views, nothing new | 34 | 25 | 25 |
| Pass with `due_only=False` after an `ALTER` of the lower view | 95 | 83 | 74 |

Wall time on R2, same probe, one session per run. `main` and the PR 26 column are one run each; the other two columns are two runs each, shown as the range over both runs and both views:

| Statement | `main` | PR 15 at `905ed30b0` | with PR 26 | with PR 26 and connector PR 6 |
| --- | ---: | ---: | ---: | ---: |
| `REFRESH` one view, nothing new | 5.4 s | 2.0 to 2.3 s | 1.5 to 1.6 s | **1.5 to 1.7 s** |
| `REFRESH` one view, one new row | 8.7 s | 7.6 to 8.0 s | 7.2 to 7.3 s | **6.3 to 6.7 s** |
| `REFRESH` one view, nothing new, first after compacting it and its source | 11.7 s | 10.2 to 11.1 s | 9.9 to 11.0 s | **8.6 to 9.1 s** |
| Same, second after | 5.2 s | 2.1 to 2.3 s | 1.5 to 1.6 s | 1.5 to 2.1 s |
| `ALTER MATERIALIZED VIEW ... SET` on two views | 6.7 s | 3.6 to 4.0 s | 3.1 s | 3.5 s |
| Scheduled pass, default, two views, nothing new | 10.8 s | 3.3 to 3.6 s | 2.9 s | 2.4 to 2.7 s |
| Scheduled pass, default, one new row through both views | 18.6 s | 14.9 to 15.6 s | 13.7 s | **12.4 to 12.5 s** |
| Pass with `due_only=False`, two views, nothing new | 11.1 s | 3.2 to 3.6 s | 2.7 s | 2.5 to 2.7 s |
| Pass with `due_only=False` after an `ALTER` of the lower view | 14.9 s | 9.1 to 10.0 s | 8.4 s | 7.7 to 7.8 s |

Outputs: [`.pr15c.r2.out`](lance-catalog-audit/probes/probe_refresh_trace.pr15c.r2.out), [`.pr15c.2.r2.out`](lance-catalog-audit/probes/probe_refresh_trace.pr15c.2.r2.out), [`.pr26-overlay.r2.out`](lance-catalog-audit/probes/probe_refresh_trace.pr26-overlay.r2.out), [`.pr26-overlay-connector6.r2.out`](lance-catalog-audit/probes/probe_refresh_trace.pr26-overlay-connector6.r2.out), [`.pr26-overlay-connector6.2.r2.out`](lance-catalog-audit/probes/probe_refresh_trace.pr26-overlay-connector6.2.r2.out). The first PR 15 run and the PR 26 run were made while four compaction-race processes used the same bucket from the same machine; the other three had it to themselves. The two PR 15 runs differ by 0.1 to 0.8 s on a statement. The view's rows were right at the end of every run.

**The adverse part of this table: a refresh that moves one row still takes more than 6 s on R2 with every change here applied**, and a pass that moves one row through two views more than 12 s. The idle cases are down by two thirds; the case with work is down by a quarter. In the 6.3 s refresh, by the trace: nine namespace lookups 2.5 s, seven dataset opens 1.9 s, the staged merge and its commit 1.2 s, transaction reads and checkouts 0.7 s. Removing the 19 avoidable requests listed below would take about 1.7 s more off. Beyond that the time is the count of requests that remain, each about 0.1 s and made one after another, so the levers left are fewer round trips per lookup and per open (one shared `lance.Session`, as upstream's connector has had since its PR 86 and the fork's connector does not, being six upstream commits behind) and making independent requests together. Neither is done or measured here.


Neither change has a Depot CI wheel. PR 26 is Python only and its base is not `main`, so no build ran; the second column is PR 15's wheel with PR 26's `daft/catalog/__lance.py` copied over it ([`probe_refresh_trace.pr26-overlay.out`](lance-catalog-audit/probes/probe_refresh_trace.pr26-overlay.out)), and the third adds the connector branch on `PYTHONPATH` ([`probe_refresh_trace.pr26-overlay-connector6.out`](lance-catalog-audit/probes/probe_refresh_trace.pr26-overlay-connector6.out)). On that overlay the 193 tests in `tests/sql` pass, as they do on PR 15's wheel, and the connector's suite passes on its branch (534 passed, 12 skipped). The published wheel pins the connector by commit; using PR 6 needs that pin moved, which is not part of either PR.

The 15 requests of an idle `REFRESH` are now one `table_exists` from the session, one describe, one open and one transaction read on the view, and one describe, one open and one transaction read on the source. Where the 57 of a refresh that moves one row go:

| What | Requests | Whose |
| --- | ---: | --- |
| Fetch the view and read its last refresh | 10 | needed |
| Stage the merge, commit, re-read the view | 10 | needed |
| Fetch the source and read its version | 5 | needed |
| Fetch the source a second time, through the session: existence check, describe, open | 8 | SQL layer: the statement resolves the source twice |
| Build a `read_lance` handle on the source while planning; the incremental path does not read through it | 8 | SQL layer, and the connector's double describe (finding 4) |
| Read the source's transactions since the recorded version | 4 | needed; grows with the number of source commits since the last refresh |
| The change read: one describe more than needed, three opens | 12 | 3 are the connector's double describe in `construct_lance_dataset_handle`, shared with upstream at `8a0a19b` |

So 19 of the 57 are still avoidable: 16 in how the statement is planned, which is the SQL layer's code and has been sent to its owner, and 3 in connector code the fork shares with upstream, where several upstream tests patch the function concerned.

**After PR 15 was merged: `main` at `77c60d39c`, PR 26 on it, and the connector synced with upstream.** PR 15 as merged also plans a refresh over the source it already loaded, which removes the second fetch of the source in the table above. The fork's connector was six upstream commits behind `8a0a19b`; one of them (upstream PR 86) opens every dataset on one shared `lance.Session` per process, so that opens after the first reuse the object store, its connection and the metadata cache. Draft [daft-lance PR 7](https://github.com/gurdasnijor/daft-lance/pull/7) merges upstream in (one conflict, in an export list). The last column also passes that session to the catalog's own open, `session=daft_lance.namespace.get_shared_session()`, one argument in `LanceTable._dataset`; it is a local branch and not a PR. Requests on the local server:

| Statement | `main` `77c60d39c` | PR 26 | PR 26, connector PR 7 | PR 26, connector PRs 7 and 6 | and the catalog on the shared session |
| --- | ---: | ---: | ---: | ---: | ---: |
| `REFRESH` one view, nothing new | 21 | 15 | 15 | 15 | 13 |
| `REFRESH` one view, one new row | 64 | 58 | 54 | 45 | 41 |
| `REFRESH` one view, nothing new, first after compacting it and its source | 90 | 84 | 79 | 70 | 59 |
| Same, second after | 21 | 15 | 15 | 15 | 13 |
| `ALTER MATERIALIZED VIEW ... SET` on two views | 34 | 28 | 28 | 28 | 26 |
| Scheduled pass, default, two views, nothing new | 34 | 25 | 25 | 25 | 21 |
| Scheduled pass, default, one new row through both views | 118 | 109 | 101 | 83 | 76 |
| Pass with `due_only=False` after an `ALTER` of the lower view | 84 | 75 | 71 | 62 | 51 |
| `compact_files` on a table of 4 fragments | 21 | 21 | 15 | 15 | 15 |

Wall time on R2, two runs of each build, one at a time with the bucket to themselves, in the order of the columns and then again. The range is over both runs and both views:

| Statement | `main` `77c60d39c` | PR 26 | PR 26, connector PRs 7 and 6 | and the catalog on the shared session |
| --- | ---: | ---: | ---: | ---: |
| `REFRESH` one view, nothing new | 1.8 to 2.3 s | 1.5 to 1.7 s | 1.5 to 1.6 s | 1.4 to 1.6 s |
| `REFRESH` one view, one new row | 6.7 to 8.0 s | 6.7 to 7.2 s | **4.5 to 5.5 s** | 4.9 to 5.3 s |
| `REFRESH` one view, nothing new, first after compacting it and its source | 9.0 to 9.9 s | 8.2 to 10.1 s | **6.6 to 7.3 s** | 6.5 to 6.9 s |
| Same, second after | 2.1 to 2.4 s | 1.4 to 1.8 s | 1.5 to 1.7 s | 1.5 to 1.7 s |
| `ALTER MATERIALIZED VIEW ... SET` on two views | 3.6 to 3.9 s | 3.1 to 3.5 s | 3.3 s | 3.2 to 4.1 s |
| Scheduled pass, default, two views, nothing new | 3.4 to 3.7 s | 2.5 to 3.0 s | 2.5 s | 2.7 to 2.8 s |
| Scheduled pass, default, one new row through both views | 14.3 to 14.5 s | 11.8 to 13.0 s | **9.2 to 9.7 s** | 8.4 to 9.4 s |
| Pass with `due_only=False` after an `ALTER` of the lower view | 8.6 to 8.8 s | 7.7 to 8.8 s | 6.2 to 6.5 s | 5.7 to 5.9 s |

What these say:

- Syncing the connector with upstream, with connector PR 6, is the change that shortens a refresh that has work: about 2 s off a one-row refresh and 3 to 5 s off a pass that moves a row through two views. It removes 13 requests and, through upstream's shared session, the new connection that each of the connector's opens made.
- PR 26 alone shortens the idle statements by 0.3 to 0.6 s and is within the noise for a refresh that has work.
- Passing the shared session to the catalog's own open removes 2 to 11 more requests and is not distinguishable from the column before it on R2, except perhaps for passes. It is not proposed: it cannot be imported until the connector pin moves, and it has to respect the rule in the next paragraph.
- **A one-row refresh is still 4.5 to 5.5 s on R2 with all of this.** Of the 41 requests left, 12 are four more `describe_table` calls on the source made inside the connector's `construct_lance_dataset_handle` after the catalog has already described it (finding 4, code shared with upstream), 9 are the three lookups the catalog and session make, 7 are the staged merge and its commit, and the rest are opens, transaction reads and checkouts at one request each.

Builds: every R2 column is `main`'s release wheel at `77c60d39c` (`0.7.26+sql.1798601349.g77c60d39cd`), with PR 26's `daft/catalog/__lance.py` copied over it for the later columns. PR 26's own Depot wheel (built from `78e787dfe`, its merge into `77c60d39c`) passed CI's tests and gave the local counts, but it is not a release build, so it was not timed. CI's wheel test list (271 tests) passes on `main`'s wheel with PR 26's file and each of the three connectors. The connector suite passes on PR 7 in the connector's own locked environment (`daft` 0.7.14, PyLance 12.0.0: 721 passed); against `main`'s published Daft wheel and PyLance 15.0.0, five connector tests fail the same way on fork `main`, on upstream `8a0a19b` alone and on the merge (batch counts in `test_lance_factory_function.py`, legacy blob rejection in `test_lance_writes.py`, two MemWAL directory tests), none on a path the views use, not investigated. `main` moved to `ab21b66fe` (upstream Daft `865feff8c` merged in) while these ran; that build was not measured.

Outputs, local: [`.main77.out`](lance-catalog-audit/probes/probe_refresh_trace.main77.out), [`.pr26.out`](lance-catalog-audit/probes/probe_refresh_trace.pr26.out), [`.pr26-sync.out`](lance-catalog-audit/probes/probe_refresh_trace.pr26-sync.out), [`.pr26-sync6.out`](lance-catalog-audit/probes/probe_refresh_trace.pr26-sync6.out), [`.pr26-session-sync6.out`](lance-catalog-audit/probes/probe_refresh_trace.pr26-session-sync6.out). R2, runs 1 and 2: [`.main77.1.r2.out`](lance-catalog-audit/probes/probe_refresh_trace.main77.1.r2.out), [`.2`](lance-catalog-audit/probes/probe_refresh_trace.main77.2.r2.out); [`.main77-pr26.1.r2.out`](lance-catalog-audit/probes/probe_refresh_trace.main77-pr26.1.r2.out), [`.2`](lance-catalog-audit/probes/probe_refresh_trace.main77-pr26.2.r2.out); [`.main77-pr26-sync6.1.r2.out`](lance-catalog-audit/probes/probe_refresh_trace.main77-pr26-sync6.1.r2.out), [`.2`](lance-catalog-audit/probes/probe_refresh_trace.main77-pr26-sync6.2.r2.out); [`.main77-pr26-session-sync6.1.r2.out`](lance-catalog-audit/probes/probe_refresh_trace.main77-pr26-session-sync6.1.r2.out), [`.2`](lance-catalog-audit/probes/probe_refresh_trace.main77-pr26-session-sync6.2.r2.out). In the names `sync` is connector PR 7 and `sync6` is PRs 7 and 6 together.

**A regression these probes did not catch.** On `main` from `77c60d39c`, a scheduled pass over two incremental views that read the same table fails one of them with `RuntimeError: Already mutably borrowed`: the handle PR 15 keeps on the table is shared by the threads the pass refreshes on, and PyLance takes it mutably. It was reported by the Recast agent and fixed by the SQL layer's owner in draft [gurdasnijor/Daft#29](https://github.com/gurdasnijor/Daft/pull/29), which hands out a copy of the kept handle and only ever replaces it (their measurement: 8 of 8 passes wrong on `main`, 0 of 8 on the PR's wheel, on R2). Every pass in this audit has one view stacked on another and never two views on one source, so none of the runs above could have shown it. Any later change to how the catalog opens a table, PR 26 and the shared session included, has to keep that rule.

**What the first refresh after a compaction or an `ALTER` of the source adds.** A row-preserving commit moves the source's version. The next refresh of the view above takes the path for new rows, finds none, and commits an empty refresh that records the new source version: after an `ALTER` of the lower view, the pass over two views is 151 requests against 114 and reports the upper view as `refreshed`. After compacting both a view and its source, the first `REFRESH` is 115 against 53: 27 more for reading back over the view's own compaction and `ALTER` commits to its last refresh, done twice, 11 for the source's history, 13 for opening the change scan, 11 for the empty commit. The second is 53 again. Not committing would save the commit's 11 requests once and leave the recorded version behind, so every later refresh would read the same history and open the same change scan again, 16 to 24 requests each time, until a row arrives. It could be avoided by comparing the source's last commit that changed rows and not its version, at the cost of reading the source's recent history on every check. As things are the commit is the cheaper of the two.

**Upstream.** Each of the three largest items has an upstream pattern, and none needs a setting:

- Compare versions before planning. The scheduled pass in PR 15 already did; a direct `REFRESH` does from `905ed30b0`.
- Resolve a namespace table once and open it by the location found. Upstream daft-lance does this for blob, compaction and sink workers (`DatasetOpenContext._open`) and shares one `lance.Session` per process (upstream PR 86); see finding 4. [PR 26](https://github.com/gurdasnijor/Daft/pull/26) does it in the catalog and [daft-lance PR 6](https://github.com/gurdasnijor/daft-lance/pull/6) in the change read, below.
- Let the open report a missing table, as upstream's `IcebergCatalog._get_table` does, and drop the second existence check; see finding 9. PR 26 keeps one lookup and uses its answer as the existence check.

**Bypasses.** One shape, a `dir` namespace with a child namespace, views of a few rows, functions that cost nothing. The R2 runs came from one machine on one afternoon; each statement was timed once per build, in a session that had already run other statements. The two builds ran one after the other, while the compaction race ran against the same bucket.

## Checked and found sound

- **A source table created by LanceDB.** Recast's upload tables are to be declared as LanceDB pydantic models and created by LanceDB. With `lancedb` 0.43.0b18 (Lance 17.0.0-beta.7) creating, appending to, compacting (`optimize()`) and deleting from the source, and Daft on PyLance 15.0.0 reading it, the PR 19 wheel creates an incremental view, picks up each append with a direct `REFRESH` and with a scheduled pass, follows the source through LanceDB's compaction, does not add a source row whose key the view holds, and after a delete in the source refuses with "Source is no longer append-only or its history changed. Use REFRESH MATERIALIZED VIEW ... FULL". LanceDB writes its own primary key as `lance-schema:unenforced-primary-key:position`, which this path does not read. Local disk, a few rows, one process at a time: [`probe_lancedb_source.pr19.out`](lance-catalog-audit/probes/probe_lancedb_source.pr19.out).

- Two concurrent refreshes of a **full** view: Lance refuses the second commit, the view is correct (finding 1, row 4).
- Views chained in one scheduled pass (full over full over source; full over incremental over source) refresh every link in that pass, on main and on PR 15.
- A source dropped and created again at the same version number is detected by its transaction UUID, on main and on PR 15.
- The `storage.*` namespace property prefix is upstream's convention.
- The fork's changes to `src/daft-checkpoint` are 7 lines that add a `Lance` file format. The store's behaviour is upstream's.

## Not verified

- A REST namespace. Any object store other than one R2 bucket reached with one static key pair from one machine. Views of more than a few rows on a real object store, and functions that take time or cost money.
- `merge_insert` under two processes on S3 with tables larger than a few rows, where it reads the key column of the whole view.
- On R2, a refresh of the compacted view itself landing between the compaction's two commits (seen only for a view stacked on it), and compaction of a view large enough that it takes longer than a refresh.
- `ALTER MATERIALIZED VIEW` racing a refresh on an object store.
- A scalar index on a view's key once rows have been added after it was built.
- The crash window between staging a refresh's files and committing them, on `main`. On PR 19 a test interrupts the commit once and checks that the view and its recorded source version are unchanged and the next refresh adds the rows.
- `Dataset::migrate_to_stable_row_ids` on an existing table.
- An endpoint that fails in the middle of a refresh; throttling.
- The cause-by-cause split of the +17 requests per refresh that remain with stable row IDs.
- Whether the `dir` namespace implements lance-namespace's own `create_materialized_view` and `refresh_materialized_view` calls.
- Two or more views of one source in one scheduled pass; the regression in finding 11 was found by another agent, not here.
- `main` at `ab21b66fe`, after upstream Daft `865feff8c` was merged in.
- The Ray runner. Incremental views require the native runner.
