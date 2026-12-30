# Design note: incremental refresh without `incremental_key`

A proposal, written before any code. The SQL surface is for the SQL views owner to agree; the mechanism is the Lance catalog's. Measurements are from [`probes/probe_refresh_token.py`](probes/probe_refresh_token.py), PyLance 15.0.0 alone, on a local S3 server ([output](probes/probe_refresh_token.out)) and on Cloudflare R2 ([output](probes/probe_refresh_token.r2.out)). Nothing here has run through Daft.

## Proposal

1. Drop `WITH (incremental_key = ...)`. A view is refreshed incrementally when its query and its source allow it, and fully otherwise. The choice is made when the view is created and stored in its definition, as today.
2. Nothing identifies a row of the view, because nothing needs to. Progress stays what it is today: the source version recorded in the view's last refresh commit, with Lance reporting the rows added since.
3. Two refreshes of one view are kept apart the way LanceDB keeps them apart: every refresh commit carries the same constant key in Lance's inserted-rows filter, so Lance refuses the second of any two that read the same view version. This replaces the primary key and `merge_insert`.

One decision is needed before code, in [The decision](#the-decision): PyLance documents that filter as read-only.

## What the engines do

| Engine | How a view becomes incremental | What tells it which rows changed | Key from the user |
| --- | --- | --- | --- |
| Snowflake dynamic tables | `REFRESH_MODE = { AUTO \| FULL \| INCREMENTAL \| ADAPTIVE \| CUSTOM_INCREMENTAL }`, default `AUTO`: "Snowflake evaluates the definition at creation time". With `INCREMENTAL`, "If the query that underlies the dynamic table can’t perform an incremental refresh, dynamic table creation fails and displays an error message." The property "can’t be changed with ALTER DYNAMIC TABLE". ([CREATE DYNAMIC TABLE](https://docs.snowflake.com/en/sql-reference/sql/create-dynamic-table)) | Change tracking on the base tables: "Change tracking must be enabled on all base objects used by a dynamic table." A base table without it is listed as a reason for full refresh. ([supported queries](https://docs.snowflake.com/en/user-guide/dynamic-tables/supported-queries)) | None. A primary key is used only for "incremental refresh downstream of full-refresh dynamic tables". |
| Databricks materialized views | "By default, Databricks automatically selects the most cost-effective refresh strategy (incremental or full)". `REFRESH POLICY` in the definition overrides it: `AUTO` (default), `INCREMENTAL`, `INCREMENTAL STRICT`, `FULL`. ([incremental refresh](https://docs.databricks.com/aws/en/ldp/incremental-refresh)) | Row tracking: "Some incremental refresh operations require row-tracking to be enabled on the queried data sources." | None. |
| LanceDB 0.43.0b18 | `create_materialized_view(name, source, query=, select=, where=, limit=, with_no_data=, auto_refresh_enabled=, auto_refresh_interval_seconds=, ...)` has no key and no mode. `refresh(full=False)`: "`full=True` forces a rebuild; otherwise the server chooses the refresh mode". (`lancedb/db.py:800`, `lancedb/materialized_view.py:211`) | The source's Lance version, recorded by the view, and the rows added since (`rust/lancedb/src/materialized_view/refresh.rs` at `738d02a`). | None. |

None of the three asks the user for a key, and none has an opt-in: the engine decides from the query, and the user can force a full rebuild.

## What identifies a row in the view

Three candidates were asked about. The third needs no identity at all, and that is the one proposed.

| Candidate | Needs | Views that yield several rows per source row | Two refreshes at once | In PyLance 15.0.0 |
| --- | --- | --- | --- | --- |
| The source's stable row ID, carried into the view as a column | A column the user did not ask for | Works only if the column is not a key, and then it keeps nothing apart | As today: Lance refuses the second commit only when both add the same key ([`probe_merge_insert_races.out`](probes/probe_merge_insert_races.out)) | Yes |
| The source's declared primary key (`lance-schema:unenforced-primary-key` = `true`, or `...:position`, which LanceDB's `set_unenforced_primary_key` writes) | A source that declares one, and a view that selects it | Same | Same | Yes |
| LanceDB's constant in the inserted-rows filter | Nothing | Works: both rows are kept (measured) | Lance refuses the second of any two, whatever rows either adds, including none (measured) | The filter class has no public constructor; the binding accepts any object with the same attributes (see the decision) |

Measured for the constant, staging two commits from one view version and committing one after the other:

| A adds | B adds | Result |
| --- | --- | --- |
| row 3 | row 3 | A commits, B refused, one copy |
| row 3 | row 4 | A commits, B refused |
| row 3 | nothing | A commits, B refused |
| nothing | row 3 | A commits, B refused |
| nothing | nothing | A commits, B refused |
| rows 3 and 3 | nothing | A commits both rows, B refused |

The third and fourth rows are the case the primary key does not cover today: a refresher with nothing to add commits over one that read a newer source version and moves the recorded version back. With the constant it cannot.

A refresh commit made after another writer's commit, from the version read before it:

| The other commit | Refresh commit |
| --- | --- |
| Compaction (two commits) | Commits on top; rows and row IDs correct |
| Schema metadata change, as `ALTER MATERIALIZED VIEW` makes | Commits on top |
| Index creation | Commits on top |
| Plain append | Refused |
| Overwrite, as `REFRESH ... FULL` makes | Refused |
| `merge_insert` with a real key, as a build before this change makes | Refused |

Same result with `max_retries` 0 and 20. LanceDB is stricter: it fails the refresh if its commit is not the next version after the one it read. Committing on top of a compaction or a settings change is what this catalog wants, and is what it does today.

**Cost.** Requests for publishing one row, with the open it needs. The constant-key commit does not read the view:

| View fragments | Today's keyed `merge_insert` | Constant-key commit | Plain append |
| ---: | ---: | ---: | ---: |
| 1 | 7 | 8 | 6 |
| 40 | 46 | 8 | 6 |

So the +1 request per refresh that remains after [gurdasnijor/Daft#19](https://github.com/gurdasnijor/Daft/pull/19), and the read of the whole key column measured at 4 million rows ([`probe_merge_insert_size.out`](probes/probe_merge_insert_size.out)), both go away for the refresh. Reading the view still costs one open per fragment, so compaction is still wanted for readers.

On R2, each timed once on a table of one-row fragments: the constant-key commit took 1.9 s at 1 fragment and 1.4 s at 40, the keyed merge 1.2 s and 1.3 s, a plain append 1.2 s and 0.9 s. At this size there is no wall-time gain: the merge reads its 40 fragments concurrently. The gain is in what is read, which grows with the view.

## How a view opts in

It does not. Following all three engines, the catalog decides at creation: a view whose query is map-only over one table of the same Lance catalog, where that table has stable row IDs, is incremental; any other view is full. `REFRESH MATERIALIZED VIEW ... FULL` stays as the way to force a rebuild.

No new setting is proposed. If the SQL owner wants the user to be able to require incremental refresh, so that creation fails when the query or source does not allow it, Snowflake's name for that is `REFRESH_MODE` with `AUTO`, `FULL` and `INCREMENTAL`, and Databricks' is `REFRESH POLICY` with `AUTO`, `INCREMENTAL`, `INCREMENTAL STRICT` and `FULL`. Without it, a user needs a way to see which mode a view got; Snowflake reports it in `SHOW DYNAMIC TABLES` with a reason. That is the SQL owner's call.

One behaviour change follows: a map-only view created today without a key is full. Under this proposal a new one like it is incremental. Existing views keep the mode their definition records.

## Views that yield several rows per source row

A view with `unnest` yields two rows for one source row and both are kept. This works with the constant because there is no key: a refresh appends whatever the query yields for the rows added to the source. It is the same within one refresh and across refreshes, which is not true today, where a second source row with a key the view holds is left out.

## What happens to "a later source row whose key the view holds is evaluated and dropped"

It goes away. Every row added to the source is evaluated once and its results are added, whether or not a column of the view repeats. Three things depend on today's behaviour:

- **A source that receives the same request twice.** Today the second row costs a function call and is then left out. Without a key it costs the call and is stored. If Recast's upload tables can receive a duplicate, it has to be kept out of the source, or filtered in the view's query. This is the one user-visible dependency I know of; the Recast owner should confirm.
- **Tests and the acceptance check** that assert a held key is not added: `test_refresh_does_not_add_a_key_the_view_holds` and the "held key" step of the R2 acceptance script.
- **Recovery after a refresh that moved progress back.** Today the key absorbs the re-evaluated rows. With the constant, progress cannot move back, so nothing needs absorbing.

A view built before the change has a key column declared as its Lance primary key. Its table is still valid. A build from before the change and one from after, refreshing the same view at once, refuse each other in the order measured (constant-key commit after a keyed merge); the other order is not measured.

## Claiming the source range before calling functions

Raised by the owner of paseo-stack PR 1789: two overlapping refreshes both run their paid functions, and Lance refuses the second only at commit.

**What Lance has.** A conditional commit, which is enough to claim:

| Claim | Second claimer from the same version | Requests | Documented API |
| --- | --- | ---: | --- |
| An empty constant-key commit whose properties name the source range | Refused before any work | 5 | No (same path as above) |
| `update_config` on one key | Refused: "Incompatible transaction" | not measured | Yes |
| `tags.create` with one name | Refused: "tag ... already exists". Measured one after the other only, not as a race | not measured | Yes |

On R2 the empty claim commit took 0.9 s, timed twice, against 9 to 12 s for a one-row refresh.

**What Lance does not have** is anything that says whether a claimer is alive. A refresher that dies after claiming leaves a claim that nothing expires, and the next refresher has to decide whether to wait or take over. Snowflake and Databricks avoid the question because one scheduler owns every refresh: Snowflake records a refresh as `SKIPPED` when "the scheduler deferred the refresh" ([refresh history](https://docs.snowflake.com/en/sql-reference/functions/dynamic_table_refresh_history)). PostgreSQL holds a lock for the session: "only one REFRESH at a time may run against any one materialized view" ([REFRESH MATERIALIZED VIEW](https://www.postgresql.org/docs/current/sql-refreshmaterializedview.html)), and the server releases it when the session ends. An object store has neither.

So a claim needs a rule for abandoned claims, and every rule I can see is a timeout, which is a setting none of the three engines has. Options, for the captain:

1. **One refresher per view, enforced by the caller.** The scheduled job is the scheduler, as in Snowflake, and it must not overlap itself. No fork change. A manual `REFRESH` during a pass still pays twice.
2. **A claim with a timeout.** About 5 requests per refresh that has rows. Needs a setting for the timeout and a decision on what a refresher does when it meets a live claim (fail, as the conflict does today, is the smallest).
3. **Leave it.** Today's behaviour: the loser pays for its calls and is refused at commit.

I recommend 1 now and 2 only if overlapping refreshes are seen in practice, because 2 adds a setting and a failure mode (a stuck claim) to save a cost that 1 avoids.

## The decision

PyLance 15.0.0 is the newest PyLance, pre-releases included (2026-11-30). `lance.InsertedRowsFilter` has properties and no constructor. `LanceOperation.Update` takes `inserted_rows_filter`, and the binding that reads it (`python/src/transaction.rs:649-678` at tag `v15.0.0`, unchanged on Lance `main` at `031322cdd`) first tries the class and otherwise reads `field_ids`, `kind` and `payload` from any object. Every measurement above passes a plain object with those three attributes. That works, and it is not documented.

Under the rule that nothing is built on an interface upstream does not define, this is the captain's call:

- **A. Use it**, with the constant LanceDB uses (`u64::MAX` on the view's first field), pinned to PyLance 15.0.0, and a test that commits two refreshes from one version and expects the second to be refused, so a PyLance that changes the binding fails the test and not a view.
- **B. Build the filter in Rust** with Lance's public `KeyExistenceFilterBuilder`, as LanceDB does. Documented API, but neither Daft nor daft-lance links Lance's Rust crate today.
- **C. Keep the key** until PyLance has a constructor. The fork's rules do not allow asking upstream for one.

I recommend A. The Lance feature is the documented one LanceDB's own views rely on; what is undocumented is six lines of Python construction, and the test covers them.

## Agreed and open after review (2026-12-30)

The SQL views agent, who owns the SQL surface, agreed to no key option and no mode option. The mode is decided at creation and stored in the definition, and `table.properties()` will say why a view was created full. A, B or C above, the loss of the held-key drop and the claim are with the captain. No mechanism is built until A, B or C is answered.

Kept as it is: an incremental view whose source had a delete or an overwrite fails and names the full refresh; it does not rebuild by itself. A rebuild runs every function again. Snowflake's `REFRESH_MODE = INCREMENTAL` and Databricks' `INCREMENTAL STRICT` are the same choice. The error has to fire only on a real delete or overwrite, which is what [gurdasnijor/Daft#23](https://github.com/gurdasnijor/Daft/pull/23) is for.

Two facts from the SQL views agent, measured by them on local disk with the wheel of [gurdasnijor/Daft#24](https://github.com/gurdasnijor/Daft/pull/24); their probe and output are in their worktree and not in this PR, and I have not repeated either:

- A source written with LanceDB's `merge_insert("id").when_not_matched_insert_all()` is accepted by an incremental view. A repeated id is not inserted into the source, and the next refresh evaluates only the new row. So a source that must not hold a request twice can refuse it at the write, with a key on the source, and the view needs none.
- An incremental view with a generator function already holds several rows per source id within one refresh.

Raised by the Recast agent and not designed here:

- A view straight over the source table has no way to recompute chosen rows short of a full rebuild. A failed call saved as NULL stays, and `DELETE FROM` a view is unsupported.
- Creating a view over many existing source rows runs every call in one commit, so one failure loses all of them.

Both ask for a refresh that commits in bounded steps. With stable row IDs, progress could be a source version and a last row ID, with at most N source rows per commit. The constant-key commit does not depend on how many source rows one commit covers, so this would change what progress records and not the commit. Nothing about it is measured.

## Not measured

- Any of this through Daft, under two processes, or with rows written by the connector. The probe stages fragments with `lance.fragment.write_fragments`.
- A keyed `merge_insert` committed after a constant-key commit.
- Stable row IDs of rows written by a constant-key commit and then read by a stacked view through `read_lance_changes`. The probe reads them with `delta().get_inserted_rows()` only.
- A claim under a real race, and any claim rule.
