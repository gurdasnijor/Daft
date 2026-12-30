# Storage requests in a scheduled materialized view refresh

`probe_requests.py` runs a source table, an incremental view over it, an
aggregate over that view and a manual view through a Lance directory catalog on
a local S3-compatible server, and counts the requests the server receives for
each step.

| File | Build |
| --- | --- |
| `before_main_b6c62c75b.out` | `main` at b6c62c75b, built from source |
| `after_pr15_9e4863527.out` | Depot wheel `0.7.26+sql.1798588882.gbb1bbc148d` from [the change](https://github.com/gurdasnijor/Daft/pull/15) |

Both used SeaweedFS 4.59, pylance 15.0.0 and daft-lance 732e89b. Request counts
do not depend on the build profile. The wall times are local and say nothing
about a remote object store.

| Step | Before | After |
| --- | ---: | ---: |
| Scheduled pass, nothing changed | 100 | 49 |
| Scheduled pass, one new source row | 240 | 211 |
| `REFRESH` of one unchanged incremental view | 60 | 55 |
| `SELECT` from a view | 29 | 29 |
| `INSERT` one row | 33 | 30 |

What is left in a pass with nothing to do: about 8 requests to open each table
through the namespace (2 to check it exists, 2 to describe it, the rest to read
its latest version), and about 13 for an incremental view to confirm its source
is still the table it read. In a pass with a new row, the connector describes
and opens the same tables again for each scan and write: 23 describe calls in
this run.
