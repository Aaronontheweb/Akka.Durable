# Work and outcomes

Part of the [Akka.Durable guide](../README.md#guide).

`Decide` returns events and work. The entity writes them in one journal batch. The runtime delivers the work after the write succeeds.

## Record work

```csharp
ctx.Persist(new ChargeRequested(attempt))
    .Then(Work.Issue(new ConfirmCharge(attempt.PaymentId, attempt.Id)));
```

Use `ctx.Then(work)` when there are no events. Register an `Effect` handler for each issued record type. Hosting checks effect types it can find in the compiled command and outcome functions. A type discovered during a decision is checked before the journal write.

The journal holds the effect under its own serializer manifest. Give effect records explicit manifests, just as you do for events. The host checks effect manifests by default. Pass `requireExplicitNames: false` to allow names derived from CLR types. The sequence number of the work row supplies the work ID. Later records track attempts and settlement. On recovery, the runtime reads the effect record from the journal and uses the current handler for its type.

## Work runs in order for each receiver

An entity decides its commands one at a time. Its work runs in the same order, for each receiver. The receiver is:

- the effect type, for an effect;
- the target entity, for an ask;
- the target workflow, for a signal.

Work for one receiver runs one item at a time, in the order the entity issued it. This is true for work from one decision, and for work from different decisions. A failed item keeps its place. Later work for the same receiver waits until the item is answered, gives up, is skipped by its guard, or expires. So when two decisions write the same value through the same effect, the last decision wins.

Work for different receivers runs side by side. An effect that keeps failing holds up only its own effect type. If one call must follow a call of another type, issue the second from `OnOutcome` when it handles the first answer.

A workflow start has a receiver of its own, for each workflow. A signal to a workflow that has not started can wait for the start, so the start never waits behind the signal. An effect that starts a workflow and waits for its outcome also has that workflow as its receiver, so two such effects for different workflows do not wait for each other.

Work that waits its turn still gives up at its deadline (`notAfter:`), even while the work before it keeps failing.

The order holds after a restart: the runtime reads it from the journal. Work that had not started before the restart starts when the work before it settles.

An attempt that runs past `EntityOptions.WorkTimeout` counts as failed, and its outcome is unknown. Work that asks another entity, or starts or signals a workflow, has the same limit: Akka's `akka.actor.ask-timeout` does not apply to work. The next work for the receiver waits until the attempt really ends. The entity cannot see an attempt that an earlier run of it started: after the entity passivates or restarts, after a shard hand-off times out, or on a node that has left the cluster. If a write must never go back, also send a version with it, and let the other system refuse an older one.

A step workflow runs the work of one step side by side, as `enterAll` asks. It does not wait for that work before it moves. When a step moves to another step or finishes, the run skips the step's work that is still pending. It records the skip with the move. `Stay` keeps the work. See [Define a workflow](step-workflows.md#define-a-workflow).

## Decide the outcome

A registration maps success and give-up to the entity's outcome type. The work runtime checks the work ID and attempt, then delivers the outcome to `OnOutcome`. Entity refs take the command type. Use `ctx.Work` for the delivery ID and attempt and `ctx.UtcNow` for the arrival time.

Set `retry:` on the registration. `Retry.Once`, `Retry.Every` and `Retry.Backoff` have an attempt limit and require `gaveUp:`. `Retry.UntilAcknowledged` has no limit. A guard (`guard:`) or deadline (`notAfter:`) also requires `gaveUp:`. Use the four-type definition for effects that can give up. A deploy applies those settings and the retry policy to pending work.

`attempts` counts all calls, including the first one. For example, `attempts: 3` allows the first call and up to two retries.

Akka.Reminders stores retry wakes. A failure to store a wake fails the operation. The journal holds work records and attempt bookkeeping.

After a service reports a failure, the retry delay starts at that failure. After recovery, the runtime uses the recorded attempt start time, plus `EntityOptions.WorkTimeout` (30 seconds by default), plus the retry delay. The timeout allows an attempt that was still running to finish before a new attempt starts. Every delivery of the work carries the same ID.

If an outcome mapper or `OnOutcome` throws, the actor holds the result in memory. It retries the decision after one second, then doubles the delay up to one minute. It logs each failure and fails a waiting ask on the first failure. Other commands can run during the wait. The retry sees the then-current state. A decision that returns `ctx.Stash()` still waits for `UnstashAll()`. A restart or passivation discards the held result. Recovery runs pending work with the same delivery ID when the policy allows another attempt. If the recorded attempt count reaches the policy limit, recovery decides the give-up with `OutcomeUnknown`. The library cannot know whether the last attempt did its work, so it does not call the service again.

## Send work to an entity or workflow

- `TargetEntity.At(id).Ask(command)` settles on a reply. Use an effect handler with `EffectContext.Ask` to map the typed reply to an outcome.
- `SomeWorkflow.Of(id).Signal(signal)` settles on acknowledgement. Use `EffectContext.Signal` to map the delivery status.
- `SomeWorkflow.Start(id, input)` settles on the start acknowledgement. Use `WorkflowEffect` in the constructor’s `effects:` argument with `StartWithOutcome(id, input)` to wait for the workflow and map its result. Give the step workflow a stable `WorkflowName`.

## Inspect pending work

Use `GetPendingWorkAsync()` to group pending work by effect or destination. Work observers report issue, attempt, give-up and settlement stages. See [Observing what entities do](observing-what-entities-do.md).
