# Work and outcomes

Part of the [Akka.Durable guide](../README.md#guide).

`Decide` returns events and work. The entity writes them in one journal batch. The runtime delivers the work after the write succeeds.

## Record work

```csharp
ctx.Persist(new ChargeRequested(attempt))
    .Then(Work.Issue(new ConfirmCharge(attempt.PaymentId, attempt.Id)));
```

Use `ctx.Then(work)` when there are no events. Work issued together can run in any order. Register an `Effect` handler for each issued record type. Hosting checks effect types it can find in the compiled decision. A type discovered during a decision is checked before the journal write.

The journal holds the effect under its own serializer manifest. The sequence number of its row supplies the work ID. Later records track attempts and settlement. On recovery, the runtime reads the effect record from the journal and uses the current handler for its type.

## Decide the outcome

A registration maps success and give-up to command cases. The work runtime accepts only the current attempt and delivers its outcome to `Decide`. It refuses the same case from a plain send. Use `ctx.Work` for the delivery ID and attempt and `ctx.UtcNow` for the arrival time.

Set `retry:` on the registration. `Retry.Once`, `Retry.Every` and `Retry.Backoff` have an attempt limit and require `gaveUp:`. `Retry.UntilAcknowledged` has no limit. The registration also supplies `@while:` and `notAfter:`. A deploy applies those settings and the retry policy to pending work.

Akka.Reminders stores retry wakes. A failure to store a wake fails the operation. The journal holds work records and attempt bookkeeping.

## Send work to an entity or workflow

- `TargetEntity.At(id).Ask(command)` settles on a reply. Use an effect handler with `EffectContext.Ask` to map the typed reply to a command.
- `SomeWorkflow.Of(id).Signal(signal)` settles on acknowledgement. Use `EffectContext.Signal` to map the delivery status.
- `SomeWorkflow.Start(id, input)` settles on the start acknowledgement. Register an effect with `StartWithOutcome(id, input)` to wait for the outcome and map it to a command. Give workflow destinations recorded by the entity an explicit name in `Define`.

## Inspect pending work

Use `GetPendingWorkAsync()` to group pending work by effect or destination. Work observers report issue, attempt, give-up and settlement stages. See [Observing what entities do](observing-what-entities-do.md).
