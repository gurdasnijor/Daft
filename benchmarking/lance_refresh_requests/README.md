# Storage requests in a scheduled materialized view refresh

`probe_requests.py` runs a source table, an incremental view over it, an
aggregate over that view and a manual view through a Lance directory catalog on
a local S3-compatible server, and counts the requests the server receives for
each step.

| File | Build |
| --- | --- |
| `before_main_b6c62c75b.out` | Depot wheel of `main` at b6c62c75b, `0.7.26+sql.1798587811.gb6c62c75b3` |
| `after_pr15_651647c55.out` | Depot wheel `0.7.26+sql.1798589747.gcc74d6a6d2` from [the change](https://github.com/gurdasnijor/Daft/pull/15) |

Both used SeaweedFS 4.59, pylance 15.0.0 and daft-lance 732e89b. The wall
times are local and say nothing about a remote object store.

| Step | Before | After |
| --- | ---: | ---: |
| Scheduled pass, nothing changed | 100 | 37 |
| The same pass after 15 more one-row refreshes | 148 | 37 |
| Scheduled pass, one new source row | 238 | 210 |
| `REFRESH` of one unchanged incremental view | 60 | 55 |
| `SELECT` from a view | 29 | 29 |
| `INSERT` one row | 33 | 30 |

Before, a pass with nothing to do cost 3 more requests after every refresh,
because it listed the view's checkpoints, and those are kept.

What is left in a pass with nothing to do: about 8 requests to open each table
through the namespace (2 to check it exists, 2 to describe it, the rest to read
its latest version), and one for an incremental view to confirm its source is
still the table it read.

Not addressed: a pass that has a new row to process still costs more after
every refresh, and the connector describes and opens the same tables again for
each scan and write (23 describe calls in this run).
