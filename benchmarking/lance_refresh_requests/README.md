# Wall time of a refresh on object storage

`probe_idle.py` creates a source and two incremental views (`va` over the source, `vc` over `va`) in a Lance
directory namespace, then times refreshes with nothing new and with three new rows. Its function sleeps one second
per row, so a step with three new rows includes three seconds of sleeping per view. It needs `together_lib.py` on
`PYTHONPATH`, the S3 credentials and `AWS_ENDPOINT` in the environment, and a root to write under:

```sh
PYTHONPATH=. python probe_idle.py <label> s3://<bucket>/<throwaway prefix>
```

The outputs here were taken from one machine against a Cloudflare R2 bucket, native runner. They are component
measurements with a stand-in function and tables of at most nine rows, not a measurement of a hosted workflow.

- `r2_published_pr24_pr15-905ed30b0.out`: the published wheel `g8dd684b2b1`, the wheel of the concurrent-refresh
  change, and this change at `905ed30b0`, one after the other.
- `r2_pr15-0ca6e3d53.out`: this change at `0ca6e3d53`, which also plans a refresh over the source it already loaded.

Each run deleted its prefix afterwards.
