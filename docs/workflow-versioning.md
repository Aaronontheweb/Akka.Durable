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

Retain the old serializer while any journal still carries the old payload.

## Change a card charge to use a handle

The first version waits for the charge service. The retry policy uses `Retry.UntilAcknowledged`.

```csharp
var charge = await ctx.Call(() => charges.StartCharge(input.Id, Durable.Delivery, Durable.Token), ChargePolicy);
```

The next version also waits for the invoice to be voided or reach its review date.

```csharp
var h = ctx.Start(() => charges.StartCharge(input.Id, Durable.Delivery, Durable.Token), ChargePolicy);
var waited = await ctx.Wait(h, until: input.ReviewAt);
if (waited is WorkflowSignal<InvoiceSignal> or WorkflowDeadline)
    await h.Stop();

var result = waited switch
{
    WorkflowCallAnswered<int> answered => $"charged/{answered.Answer}",
    WorkflowSignal<InvoiceSignal> stopped => stopped.Signal switch
    {
        VoidRequested cancel => $"cancelled/{cancel.Reason}",
    },
    WorkflowDeadline => "deadline",
};
```

A run past the call gets its recorded answer. It keeps the same next step. A run still retrying keeps the call's step, delivery ID and attempt count. It can now take a void signal and stop the charge. It can also keep retrying. A new run can read signals from its first wait.

When a signal or deadline wins, the wait uses the next step. Only runs that record such a winner have this extra step. This example stops the call. To keep it running, leave out the stop and wait again on the same handle. Use a deadline from the input or a step that the old path already runs.

A plain call can read a handle's answer or resume its pending retry if the handle recorded no signal, deadline or stop. A stopped call parks at the call step. A run with a recorded handle wait parks when the plain path skips it, even if the call answered. Keep the handle path for these inputs until their runs finish.

## Rename a variable in a recorded call

```csharp
var invoiceNumber = input.Id;
var charge = await ctx.Call(() => charges.StartCharge(invoiceNumber, Durable.Delivery, Durable.Token));
```

```csharp
var invoiceId = input.Id;
var charge = ctx.Start(() => charges.StartCharge(invoiceId, Durable.Delivery, Durable.Token));
var result = await ctx.Wait(charge);
```

The call still uses the original step. The new variable changes the expression text, so runs past the call park at that step. Status shows both texts. An adapter can release every affected run. Bind it to `StoredWorkflowStep` under the journal plugin.

```csharp
public sealed class RenameChargeKey : IReadEventAdapter
{
    private const string Old = "() => charges.StartCharge(invoiceNumber, Durable.Delivery, Durable.Token)";
    private const string New = "() => charges.StartCharge(invoiceId, Durable.Delivery, Durable.Token)";

    public IEventSequence FromJournal(object evt, string manifest) => EventSequence.Single(
        evt is StoredWorkflowStep { Key.Kind: "Call", Key.Expression: Old } step
            && step.Key.Operation?.StartsWith(typeof(IInvoiceCharges).FullName + ".StartCharge ", StringComparison.Ordinal) == true
            ? step with { Key = step.Key with { Expression = New } }
            : evt);
}
```

An operator can accept the new key for one named run and step. Check the recorded and current text before you approve it.

```csharp
var parked = await run.GetStatusAsync(ct);
if (parked is { State: WorkflowRunState.Parked, Step: 1, Operation: { } key })
    await run.AcceptStepKeyAsync(1, key, ct);
```

The journal keeps the approval. Replay checks the approved key and still checks the answer type. Use a read adapter to change the answer type.

## Change a signal or deadline

Update exhaustive switches over the workflow signal when you add a case. This includes switches over signals returned from call and child waits.

A pending wait keeps the deadline in its reminder row. If the row is missing when the run activates, it uses the current deadline expression. A deadline that already won keeps the time in its recorded answer.

## Check an upgrade

Use `JournalFixture.CaptureAsync` to save a SQLite journal from a host with the old writer. Keep one run past the call and one in its retry wait. Use `JournalFixture.RecoverAsync` to open a copy from the new reader. Bind its adapter if you changed the stored shape. Assert the old path, the outcome, and the number of service calls. Start a new run with the new input version and assert its path too.

When replay finds a mismatch, `GetStatusAsync` shows `Parked`, the step number, and both step identities. When a reader meets an unknown step or answer kind in a workflow record, it parks at that step. A reader that knows that kind can activate the run and replay it.

Upgrade all workflow hosts to alpha.6 before new code writes handle waits or stops. Alpha.5's `CallSignal` and `CallDeadline` answer kinds never reached production. Alpha.6 removes them and parks any run that still has one. The status names the retired kind. Start test runs with a fresh journal if they carry those alpha.5 answers.
