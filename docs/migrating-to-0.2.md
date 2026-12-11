# Migrate to 0.2

Part of the [Akka.Durable guide](../README.md#guide).

## Move from alpha.10 to alpha.11

Update Akka.NET to 1.6.0-beta9. Start with a fresh journal. V2 writes generated payloads inline and omits empty manifests. 0.2.0 is still undeployed and has no migration for earlier alpha journals.

Remove the `CreateSerializerDetails` declarations from your V2 serializer classes. Keep the calls to `WithCustomSerializer`. For F# protocols, use the C# bridge in [Write an entity with effects in F#](entities-in-fsharp.md) or [Write a workflow in F#](workflows-in-fsharp.md).

## Move from alpha.9 to alpha.10

Replace `ctx.Fail(request, reason)` with `ctx.Fail(reason)`. Replace the step run's `GetStatus` with `GetStatusAsync`.

## Move entities from alpha.8 to alpha.9

Remove `ToCommand` from askable cases. Keep `IReplies<TCommand, TReply>` on each case. Give an F# askable case its own payload record if two cases share the same payload type.

Move effect registrations into the definition constructor's `effects:` argument. In F#, return the result from `ctx` directly from `Decide` and `OnOutcome`.

The effect registration argument `while:` becomes `guard:`.

## Move entity work from alpha.7

Replace an entity's `Work<…>.Call` with `Work.Issue(record)`. Move the business arguments and any data from `with:` into the effect record. Register one handler for that record in the definition constructor with `effects:`.

```csharp
// In Decide
ctx.Persist(new ReceiptRequested(receipt.Id))
    .Then(Work.Issue(new SendReceipt(receipt.Id, receipt.Address)));

// In the entity constructor
effects: e => e
    .Effect((IReceiptSender sender, SendReceipt effect) =>
            sender.SendAsync(effect.Id, effect.Address, Durable.Token),
        answer: effect => new ReceiptSent(effect.Id),
        gaveUp: (effect, failure) => new ReceiptFailed(effect.Id, failure.Reason.ToString()),
        retry: Retry.Every(TimeSpan.FromSeconds(5), 2))
```

Put answer and give-up records in a separate outcome type. Add the type to `EntityDefinition<TState, TCommand, TEvent, TOutcome>` and pass `OnOutcome` to handle its cases. Bind a serializer for the effect record. Move the retry policy, guard and deadline to the effect registration. Changing these settings applies to pending effects after a deploy.

Remove entity service and continuation pins. Durable-await workflows still use their existing call pins and replay keys.

Direct entity asks and workflow starts or signals still use `Then`. To handle a reply, signal status or workflow outcome, issue an effect that maps it to an outcome. See [Work and outcomes](work-and-continuations.md).

## Move entities from 0.1

Keep the effect record. Replace `Execute` and `Run` with `Then(Work.Issue(record))`. Move `AddEffectHandler` registration to the definition constructor with `effects:`. Use `WorkDelivery` and `Durable.Delivery` for delivery identity and `EntityOptions.WorkTimeout` for the attempt limit in time.

## Move an alpha.2 workflow to durable await

Keep the input, outside signal cases and outcome union. Put the sequence in an `async Durable<TOutcome> Run` method on a `Workflow<TInput, TSignal, TOutcome>` class. Put I/O in `ctx.Call` and use the timed `Wait` overload for business dates. Move the cancel case into the signal union.

This alpha.2 slice waits for a notice that the invoice is paid. The table decides how to finish. `Waiting`, `Paid` and `Settled` are cases in the old state, fact and outcome types.

```csharp
static WorkList<InvoiceFact> Work(InvoiceState state, WorkContext<InvoiceInput, InvoiceFact> ctx) =>
    ctx.Nothing();

static Transition<InvoiceState, InvoiceOutcome> Decide(
    InvoiceState state, InvoiceFact fact, DecideContext<InvoiceInput, InvoiceState, InvoiceOutcome> ctx) =>
    (state, fact) switch
    {
        (Waiting, Paid paid) => ctx.Finish(new Settled(paid.PaymentId)),
    };
```

In durable await, put that wait and its outcome in the same method.

```csharp
public readonly union InvoiceSignal(Paid);

public sealed class AwaitPayment : Workflow<InvoiceInput, InvoiceSignal, InvoiceOutcome>
{
    public static readonly WorkflowType<InvoiceInput, InvoiceSignal, InvoiceOutcome> Definition =
        Define<AwaitPayment>("await-invoice-payment");

    protected override async Durable<InvoiceOutcome> Run(InvoiceInput input, WorkflowContext<InvoiceSignal> ctx) =>
        (await ctx.Wait()) switch
        {
            Paid paid => new Settled(paid.PaymentId),
        };
}
```

Pass the typed address to `WithDurableWorkflow`. Register call services with DI and remove `AddWorkflowEffectHandler` registrations. Move retry and give-up decisions to each `ctx.Call`. Use `WorkDelivery` with `Durable.Delivery` for a stable call ID. Replace a ref from `IWorkflowRefs.Get(id)` with `Definition.Ref(system, id)`. Replace `Notify(fact)` with `Signal(signal, signalId)`. Use `WorkflowEffect` in the entity constructor’s `effects:` argument when the entity needs the workflow outcome. See the [workflow tutorial](workflow-tutorial.md) for a run that also performs calls.

In F#, derive from `FSharpWorkflow` and write `Run` with `durable { }`. Keep the signal and outcome as F# discriminated unions. See [Write a workflow in F#](workflows-in-fsharp.md).

Remove the `Aaron.Akka.Durable.Streams` package reference. Its last version is 0.2.0-alpha.2. Core now includes the same `Akka.Durable.Streams` namespace.

For a workflow Streams stage, pass `id => Definition.Ref(system, id)` instead of `IWorkflowRefs`. `Notify` takes an ID, a typed signal and a stable signal ID. It emits `WorkflowSignalStatus`. The workflow takes an accepted signal from the inbox at its next wait. `Until` and `Watch` now report `WorkflowRunStatus<TOutcome>`.

Alpha.3 removes the alpha.2 workflow engine and its `durable-wf-*` serializers. Drain alpha.2 runs on alpha.2 before cutover. Start new runs with clean workflow storage. Include the old workflow journals, snapshots and reminder rows in the storage cutover. Alpha.3 cannot recover those runs. To upgrade the code of a run started by the new engine, see [Workflow versioning](workflow-versioning.md).

## Stored data

Alpha.8 has a new entity work format. Use clean entity storage when moving from alpha.7 or earlier. Stop writers before switching versions. Workflow replay keys keep their alpha.7 format.

Draining completes delivery. It does not remove the old records from the journal. Recovery must start from data the new version can read. With test data, reset the affected journals, snapshots and reminder rows together. To keep domain history, export the domain data you need and rebuild the entity in a new store before cutting over. Check that the rebuilt state matches the old state. Keep application event manifests stable when reusing the events.

## Move from durable await to steps

Finish existing runs on durable await. Use a step workflow for new runs. Store the data that the next handler needs in its step record.

Before, a method could wait for a signal and make the decision when it resumed.

```csharp
protected override async Durable<PaymentOutcome> Run(Payment input, WorkflowContext<PaymentSignal> ctx)
{
    var signal = await ctx.Wait();
    return signal is ChargePaid ? new CardPaid() : new CardPaymentStopped(input.Id);
}
```

Now the signal handler decides from the current step record.

```csharp
steps: s => s.Step<Charging>(on: o => o
    .Signal<ChargePaid>((_, _, ctx) => ctx.Finish(new CardPaid()))
    .Signal<CancelRequested>((step, _, ctx) => ctx.Finish(new CardPaymentStopped(step.Payment))))
```

Replace durable await's `failure.Error` with `WorkGaveUp.Error` in a step effect's `gaveUp:` mapper. If the actor restarts before the give-up commits and the last allowed attempt is still pending, the mapper gets `OutcomeUnknown` and a null error.

Pass the first step record to `Start`. Use `enter:` and the same `effects:` registrations as entities for I/O. See [Step workflows](step-workflows.md).
