# Version a workflow

This page follows [Entity versioning](entity-versioning.md). It uses the same Akka.Persistence read adapters and old-writer/new-reader tests.

## Keep the old path

Put a version in the workflow's input. An input written before the field existed reads with the default value. Give that value the old behavior. Send a new value when you start a run that should take a new path.

```csharp
public sealed record CollectionInput(string Invoice, EntityId Intent, DateTimeOffset ReviewAt, int Version = 0);

var amount = input.Version >= 2
    ? await ctx.Call(() => rows.LookupCurrentAmount(input.Invoice))
    : await ctx.Call(() => rows.LookupOriginalAmount(input.Invoice));
```

Keep the order and meaning of the old steps. This includes the source text inside a call expression. A change to a helper used in an expression can also change its meaning. Give the change its own input version. Read time through `ctx.Now` and keep the new path separate from the old one.

## Adapt a stored answer

Bind an `IReadEventAdapter` to `StoredWorkflowStep` under the journal plugin. Restrict the adapter to the intended kind and operation. Use `WithAnswer` when you replace the payload. It keeps the framework encoding for scalar values.

```csharp
public sealed class TranslateChargeReply : IReadEventAdapter
{
    public IEventSequence FromJournal(object evt, string manifest) => EventSequence.Single(
        evt is StoredWorkflowStep { Key.Kind: "Call" } step && step.ReadAnswer() is OldChargeReply old
            ? step.WithAnswer(new ChargeReply(old.PaymentId))
            : evt);
}
```

Read adapters can also update the step identity when a verified rename changes it. Check that the new step still means the same thing and expects the same answer. Retain the old serializer while any journal still carries the old payload.

## Check an upgrade

Use `JournalFixture.CaptureAsync` to save a SQLite journal from a host with the old writer. Stop it after it commits an answer and before the next wait settles. Use `JournalFixture.RecoverAsync` to open a copy from the new reader. Bind its adapter if you changed the stored shape. Assert the old path, the outcome, and the number of service calls. Start a new run with the new input version and assert its path too.

When replay finds a mismatch, `GetStatusAsync` shows `Parked`, the step number, and both step identities. The run stops before the new step can use the old answer. Restore the old path or install a verified read adapter. A new activation uses the same journal and checks it again.
