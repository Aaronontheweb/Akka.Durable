# Workflow rules

Durable await is obsolete and is removed in 0.2.0-beta.1. See [Step workflows](step-workflows.md).

Part of the [Akka.Durable guide](../README.md#guide).

## Replay

`Run` starts again from its input when an answer commits. Each answered step returns the value from the journal. An unanswered await supplies the next request. A call started with `ctx.Start` can run while another step waits. Keep calculations between steps pure. Use `ctx.Now` in place of the system clock. It records the time the first time the step runs.

Await operations from the workflow context, a call handle or a child handle. Use `ctx.Call` to perform I/O. The `Durable<T>` builder rejects a foreign await when it tries to suspend `Run`. C# bypasses the builder for an already-completed awaiter. Keep ordinary `Task` awaits inside services in both cases.

A replay checks the step kind, target, operation and source expression where one is available. An incompatible step parks the run. See [Workflow versioning](workflow-versioning.md).

## Delivery

An unanswered request can run again. A service gets the same ID in `Durable.Delivery.Id`. A workflow question carries that ID in the entity's `DecisionContext.DeliveryId`. The receiver uses a stable business key or the delivery ID to recognize a repeat. The workflow journals a call answer before `Run` can read it.

A service call resolves its receiver from a fresh DI scope. A call with no retry policy retries until it gets an answer. It records each failure and waits one second before the first retry. The wait doubles after each failure up to one minute.

Use a bounded retry with `gaveUp:` when the workflow has a decision to make after the last try. The give-up answer includes `RetriesExhausted`, the number of started attempts, and the last error. If the host stops during the last attempt, recovery exhausts the call. It uses the last recorded error, or reports the interruption if no error was recorded. Keep the give-up function pure because replay can evaluate it again. `.Describe(...)` adds the business context to status and failure logs.

## Signals and deadlines

A signal waits in the inbox until a `Wait` consumes it. A plain `await ctx.Call(...)` lets signals queue until the next wait. To check for a held signal at a decision point, use `await ctx.Wait(until: ctx.Now)` and handle the deadline as well. Add cancellation as a case in your own signal union. Include the reason and who requested it in the signal.

A future deadline lives in Akka.Reminders under the run and step. The journal holds the answer when a wait settles. A refused reminder write fails the operation. There is no fallback timer. Once a step settles, a late wake for that step cannot answer another wait.

## Call handles

`ctx.Start(() => service.Method(...), policy)` takes the same step as a plain call. `ctx.Wait(handle)` waits for an answer or a signal. Pass `until:` to add a deadline. A signal or deadline that wins is recorded on its own step. The call can keep retrying while the workflow handles that result. You can wait on the same handle again. An answer uses the call's step, including a bounded retry's mapped give-up value.

Await `handle.Stop()` to stop retries. The runtime removes the call's wake before it records the stop. A refused removal fails the operation and sends a negative acknowledgement. A late answer or wake for a stopped call is acknowledged and dropped. An attempt that left the host may still have done its work.

A wait after an explicit stop fails and names the call's step. If `Run` returns after waiting on an unanswered handle, the runtime uses the same stop before it records completion. A handle that the workflow never waits on causes completion to fail.

## Children

`ctx.Start(Child.Definition, input)` returns a handle after the child accepts its start. Its ID comes from the parent and the start step. Start several children before awaiting their results to let them work at the same time. `ctx.WhenAll(first, second)` joins children of the same protocol and returns their outcomes in handle order.

`await child` returns the child's outcome union. `await ctx.Wait(child, until: deadline)` returns a child outcome, a signal or a deadline. A result that loses the wait stays available to a later step. Each child outcome is consumed once. Keep the value from the await if you need it again.

The parent may finish while its children keep running. Use `await child.Signal(...)` with the child's cancel case to ask that child to stop. A completed parent acknowledges a later child outcome and drops it. The child retries outcome delivery until it gets that acknowledgement.
