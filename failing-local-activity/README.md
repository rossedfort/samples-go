# Failing local activity

This sample combines several common Temporal building blocks in a single Workflow:

1. **Simple activities** – `Greet` and `Echo` run sequentially.
2. **Asynchronous data processing** – a batch of records is fanned out to
   concurrent `ProcessRecord` activity executions and the results are gathered
   back in order (fan-out / fan-in).
3. **An intentionally failing local activity** – `FlakyLocalActivity` fails on
   its first 50 attempts and succeeds on the 51st. It reads
   `activity.GetInfo(ctx).Attempt` to decide when to stop failing, and a
   `RetryPolicy` on the `LocalActivityOptions` drives the retries.

Local activities retry in-process (within a single Workflow Task), so the retry
intervals are kept small to stay within the Workflow Task timeout.

### Steps to run this sample

1. Run a [Temporal service](https://github.com/temporalio/samples-go/tree/main/#how-to-use).

2. Run the following command to start the worker:

```
go run failing-local-activity/worker/main.go
```

3. Run the following command to start the example:

```
go run failing-local-activity/starter/main.go
```

The worker logs show the flaky local activity failing 50 times and then
succeeding, and the starter prints the final workflow result.
