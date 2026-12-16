# Migrate to 0.2

Part of the [Akka.Durable guide](../README.md#guide).

## Move to beta.3

An effect handler takes the attempt's `EffectContext` as its first parameter. The static `Durable` class is removed.

- Add `EffectContext context` before the service: `(ICourier courier, BookCourier effect)` becomes `(EffectContext context, ICourier courier, BookCourier effect)`.
- Replace `Durable.Token` with `context.Token`, and `Durable.Delivery` with `context.Delivery`.
- A handler that takes `EffectContext` in place of a service, to ask another entity, keeps its shape: `(EffectContext context, ReserveStock effect)`.

A handler in the old shape no longer compiles. Nothing changes at run time, and no stored format changes.

## Move to beta.1

Beta.1 removes the durable await engine. Start new step workflow runs with new journal and reminder identities. Beta.1 cannot recover a run written by the await engine. Finish any pending start or signal work from an entity to an await workflow before the upgrade. Beta.1 cannot recover that work.

| In an await workflow | In a step workflow |
| --- | --- |
| A stage in the body of `Run` | A step record with the data needed in that stage |
| `ctx.Call` | An effect issued in `enter:` or `enterAll:`. Map its result with `answer:` and handle it with `Answer<T>`. |
| `ctx.Wait(until:)` | `wakeAt:` returns the date from the step record. A `Wake` rule decides what happens at that time. |
| A signal read from a wait | A `Signal<T>` rule in the step. Use `InEveryStep` for common rules, such as cancellation. |
| A child workflow | Use a separate step workflow run with its own ID. A registered effect can start it. Pass messages between runs with signals. |
| `ctx.Now` | Read `ctx.UtcNow` in a step handler. |
| Returning an outcome | `ctx.Finish(outcome)` in the rule that knows the result |

Declare the steps with `StepWorkflow` and register them with `WithStepWorkflow`. Pass the initial step record to `Start`. A stream uses the typed step run ref. Its `Until` and `Watch` stages read `StepWorkflowStatus<TStep, TOutcome>`.

Keep using the same ID when you retry a signal. A run remembers the ID even if its rule ignores the signal.

Remove the `Aaron.Akka.Durable.FSharp` reference. Use the core package and Akka.NET Serialization V2 for the payloads. See [Write a workflow in F#](workflows-in-fsharp.md).

See [Step workflows](step-workflows.md#define-a-workflow) for an example. Check the [reminder store upgrade](hosting.md) before you deploy.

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
    .Effect((EffectContext context, IReceiptSender sender, SendReceipt effect) =>
            sender.SendAsync(effect.Id, effect.Address, context.Token),
        answer: effect => new ReceiptSent(effect.Id),
        gaveUp: (effect, failure) => new ReceiptFailed(effect.Id, failure.Reason.ToString()),
        retry: Retry.Every(TimeSpan.FromSeconds(5), 2))
```

Put answer and give-up records in a separate outcome type. Add the type to `EntityDefinition<TState, TCommand, TEvent, TOutcome>` and pass `OnOutcome` to handle its cases. Bind a serializer for the effect record. Move the retry policy, guard and deadline to the effect registration. Changing these settings applies to pending effects after a deploy.

Remove entity service and continuation pins.

Direct entity asks and workflow starts or signals still use `Then`. To handle a reply, signal status or workflow outcome, issue an effect that maps it to an outcome. See [Work and outcomes](work-and-continuations.md).

## Move entities from 0.1

Keep the effect record. Replace `Execute` and `Run` with `Then(Work.Issue(record))`. In 0.1, the effects of one decision ran in the order you declared them. Issued work [runs in order for each receiver](work-and-continuations.md#work-runs-in-order-for-each-receiver). Move `AddEffectHandler` registration to the definition constructor with `effects:`. Use `WorkDelivery` and `context.Delivery` for delivery identity and `EntityOptions.WorkTimeout` for the attempt limit in time.
