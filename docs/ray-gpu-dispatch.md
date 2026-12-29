# Experimental GPU dispatch for Daft on Ray

This branch starts at Daft `v0.7.26` and carries the four commits of [Eventual-Inc/Daft#7369](https://github.com/Eventual-Inc/Daft/pull/7369) through `3c4aa38f`. Its downstream version is `0.7.26+dispatch.2`. Use the same build on the driver, Ray head and workers.

## Opt in

Set `DAFT_GPU_SLOTS` in both the environment building the query and the Ray plan runner. The value is a JSON object mapping a custom Ray resource name to a positive integer. For example, `{"inference":4}` enables up to four actors per eligible operator. Each GPU node must advertise the corresponding custom resource. Ray's own node limits still govern the cluster across queries.

A synchronous GPU class can use a one-row batch method to expose independent rows even when the SQL input fits in one partition. The class declares its resource needs. It can omit the actor count.

```python
import daft


@daft.cls(gpus=1, ray_options={"resources": {"inference": 1}})
class Predictor:
    @daft.method.batch(batch_size=1, return_dtype=daft.DataType.int64())
    def predict(self, values):
        return values
```

This example only illustrates scheduling. A real predictor can load its model in the constructor and reuse it for every batch assigned to the actor.

The opt-in applies to one GPU per actor, one named custom resource and a pool minimum of one. The driver uses the deployment limit as the default when the UDF has no explicit maximum. The runner enforces the lower of the resulting plan maximum and its own configured limit. A client that plans without this setting can still produce a single-actor plan. Other pools retain the behavior of the upstream PR.

## How it works

Cached plans hold dispatch handles. Each handle borrows an actor from the existing Flotilla runner when input arrives. The worker sends the partition directly to that actor and returns the handle when evaluation finishes. New actors start concurrently. A returning actor can serve queued input before an extra actor becomes ready. If all starts fail and no actor can serve the queue, the error reaches the caller.

The [integration cases](../tests/integration/ray/test_udf_actor_dispatch.py) use local Ray logical GPUs and timed CPU work. They check overlapping calls, reuse, startup timeouts, a lower explicit maximum and cleanup. Run these in a fresh process with the Ray runner and the integration marker. They do not exercise physical GPU inference, an external cloud autoscaler or worker loss with a live lease.

## Failure during evaluation

In dispatch.2 a lost or unavailable leased GPU actor fails the query and tears down its pool. Propagating a nested Ray actor failure as a worker loss could resubmit the entire containing partition, including previously evaluated rows. The regression test exits an actor during evaluation and checks for replay and cleanup. A separate loss of the worker executing the enclosing plan can still cause replay. Applications with external side effects need their own reconciliation before retrying failed jobs.
