# Version a workflow

Durable await is obsolete and is removed in 0.2.0-beta.1. See [Step workflows](step-workflows.md).

This page follows [Entity versioning](entity-versioning.md). It uses the same Akka.Persistence read adapters and old-writer/new-reader tests.

## Keep the old path

If a workflow's path changes for runs in flight, give the new workflow a new type name. Keep the old type registered until its runs end. Send new starts to the new type.

```csharp
akka.WithDurableWorkflow(CollectInvoice.Definition)
    .WithDurableWorkflow(CollectInvoiceV2.Definition);
```

Keep the order and meaning of the old steps. Replay compares the step number, kind, target, operation name and signature. A durable operation name takes the place of the CLR service and method names. Replay reads recorded answers even if the argument to the same method changes. Treat a change to the meaning of a call argument as a path change. Keep recorded paths in a test and replay them before an upgrade. See [Check for stored work breaks](version-break-checks.md).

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
var charge = await ctx.Call(() =>
    charges.StartCharge(invoiceId, Durable.Delivery, Durable.Token));
```

This is safe. The variable rename and line break preserve the call's identity. The journal still keeps the expression text for status and error messages.

## Release a parked run

When replay finds a mismatch, `GetStatusAsync` shows `Parked`, the step number and both step identities. A call to `Start` for an existing parked run returns `AlreadyParked`. `Signal` stores the signal and returns `WorkflowSignalStatus.Parked`. Repeating the signal ID while the run is parked returns the same status and adds no inbox entry.

Restore compatible code to release the run on its next activation. An operator can also accept a compatible replacement key for a named run and step. Check the old and new operations and the recorded answer before approving it.

```csharp
var parked = await run.GetStatusAsync(ct);
if (parked is { State: WorkflowRunState.Parked, Step: 1, Operation: { } key })
    await run.AcceptStepKeyAsync(1, key, ct);
```

The journal keeps the approval. Replay checks the approved key and the answer type. The run consumes held signals at its waits after it resumes.

Use a read adapter to update keys or answers across runs. Match the step number, kind, target and full operation signature as needed to select the intended records. A pending attempt or stopped call can also carry the old key. Check the relevant records when testing the upgrade.

For example, an adapter for a recorded answer can replace a pinned operation name after you verify that the new operation uses the same signature and the recorded answer still applies.

```csharp
public sealed class RenameChargeOperation : IReadEventAdapter
{
    private const string Signature =
        "System.Threading.Tasks.Task`1@System.Private.CoreLib<System.Int32@System.Private.CoreLib>" +
        "(System.String@System.Private.CoreLib)";
    private const string Old = "invoice.charge.v1 " + Signature;
    private const string New = "invoice.start-charge.v1 " + Signature;

    public IEventSequence FromJournal(object evt, string manifest) => EventSequence.Single(
        evt is StoredWorkflowStep { Step: 1, Key: { Kind: "Call", Target: null, Operation: Old } } step
            ? step with { Key = step.Key with { Operation = New } }
            : evt);
}
```

## Change a signal or deadline

Update exhaustive switches over the workflow signal when you add a case. This includes switches over signals returned from call and child waits.

A pending wait keeps the deadline in its reminder row. If the row is missing when the run activates, it uses the current deadline expression. A deadline that already won keeps the time in its recorded answer.

## Check an upgrade

Add `Aaron.Akka.Durable.TestKit.Xunit` for the SQLite journal fixture. Use `JournalFixture.CaptureAsync` to save a SQLite journal from a host with the old writer. Keep one run past the call and one in its retry wait. Use `JournalFixture.RecoverAsync` to open a copy from the new reader. Bind its adapter if you changed the stored shape. Assert the old path, the outcome, and the number of service calls. Start a run on the new workflow type and assert its path too.

When a reader meets an unknown step or answer kind in a workflow record, it parks at that step. A reader that knows that kind can activate the run and replay it.

Upgrade all workflow hosts to alpha.6 before new code writes handle waits or stops. Alpha.5's `CallSignal` and `CallDeadline` answer kinds never reached production. Alpha.6 removes them and parks any run that still has one. The status names the retired kind. Start test runs with a fresh journal if they carry those alpha.5 answers.
