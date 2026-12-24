# Step workflows

Part of the [Akka.Durable guide](../README.md#guide).

A run has one current step. The step is a record that holds the data the run needs at that point. Use a union for the steps, a separate union for outside signals, and another for work answers. Use `NoMessage` for a protocol with no cases.

The journal stores the step record when the run moves, the work it issues on entry, and the outcome when it finishes. Work delivery uses the entity engine. Recovery loads the stored work. If you change an entry function, the change applies the next time a run enters that step.

## Define a workflow

Declare the initial step first. The host and `StepScenario.For` reject stored types without an explicit manifest ending in `-v` followed by a positive integer, such as `-v1` or `-v2`. The host also checks that Akka can serialize them.

Start with the records. `Charging` and `WaitingToRetry` each store the payment ID and attempt number. The signal records carry results and cancellation from outside the run. The answer records carry the result of starting a charge.

```csharp
using Akka.Durable;
using Akka.Serialization.V2;

public interface IPaymentPayload;

[AkkaSerializer<IPaymentPayload>("card-payment", 23001)]
public sealed partial class PaymentSerializer : AkkaSerializer;

public readonly union PaymentStep(Charging, WaitingToRetry);
public readonly union PaymentSignal(ChargePaid, ChargeDeclined, CancelRequested);
public readonly union PaymentAnswer(ChargeStarted, ChargeUnavailable);
public readonly union PaymentOutcome(CardPaid, CardFailedForGood, CardPaymentStopped);

[AkkaSerializable(Manifest = "charging-v1")]
public sealed record Charging([property: AkkaField(0)] string Payment,
    [property: AkkaField(1)] int Attempt) : IPaymentPayload;

[AkkaSerializable(Manifest = "waiting-to-retry-v1")]
public sealed record WaitingToRetry([property: AkkaField(0)] string Payment,
    [property: AkkaField(1)] int Attempt) : IPaymentPayload;

[AkkaSerializable(Manifest = "charge-paid-v1", AllowEmpty = true)]
public sealed record ChargePaid : IPaymentPayload;

[AkkaSerializable(Manifest = "charge-declined-v1", AllowEmpty = true)]
public sealed record ChargeDeclined : IPaymentPayload;

[AkkaSerializable(Manifest = "cancel-requested-v1")]
public sealed record CancelRequested([property: AkkaField(0)] string Reason) : IPaymentPayload;

[AkkaSerializable(Manifest = "charge-started-v1")]
public sealed record ChargeStarted([property: AkkaField(0)] string Id) : IPaymentPayload;

[AkkaSerializable(Manifest = "charge-unavailable-v1")]
public sealed record ChargeUnavailable([property: AkkaField(0)] WorkGiveUpReason Reason) : IPaymentPayload;

[AkkaSerializable(Manifest = "card-paid-v1", AllowEmpty = true)]
public sealed record CardPaid : IPaymentPayload;

[AkkaSerializable(Manifest = "card-failed-for-good-v1", AllowEmpty = true)]
public sealed record CardFailedForGood : IPaymentPayload;

[AkkaSerializable(Manifest = "card-payment-stopped-v1")]
public sealed record CardPaymentStopped([property: AkkaField(0)] string Reason) : IPaymentPayload;

[AkkaSerializable(Manifest = "start-charge-v1")]
public sealed record StartCharge([property: AkkaField(0)] string Payment) : IPaymentPayload;

public interface ICardCharges
{
    Task<string> Start(string payment, string deliveryId, CancellationToken ct);
}
```

Declare `Charging` first. On entry it issues `StartCharge`. The service uses `context.Delivery.Id` to recognize repeats. When it accepts the request, the run stays in `Charging` until a signal arrives. A declined charge can send the run to `WaitingToRetry`. Its wake enters `Charging` with the next attempt number. The cancellation rule goes in `InEveryStep` so it works in both steps.

```csharp
public static class CardPaymentWorkflow
{
    public static readonly StepWorkflow<PaymentStep, PaymentSignal, PaymentAnswer, PaymentOutcome> Definition =
        new(new WorkflowName("card-payment"),
            steps: s => s
                .Step<Charging>(enter: step => Work.Issue(new StartCharge(step.Payment)), on: o => o
                    .Answer<ChargeStarted>((step, _, ctx) => ctx.Stay(step))
                    .Answer<ChargeUnavailable>((step, _, ctx) => ctx.Go(new WaitingToRetry(step.Payment, step.Attempt)))
                    .Signal<ChargePaid>((_, _, ctx) => ctx.Finish(new CardPaid()))
                    .Signal<ChargeDeclined>((step, _, ctx) => step.Attempt >= 3
                        ? ctx.Finish(new CardFailedForGood())
                        : ctx.Go(new WaitingToRetry(step.Payment, step.Attempt))))
                .Step<WaitingToRetry>(wait: step => step.Attempt == 1 ? TimeSpan.FromHours(1) : TimeSpan.FromDays(1), on: o => o
                    .Wake((step, ctx) => ctx.Go(new Charging(step.Payment, step.Attempt + 1)))
                    .Signal<ChargePaid>((_, _, ctx) => ctx.Finish(new CardPaid()))
                    .Ignore<ChargeDeclined>())
                .InEveryStep(o => o
                    .Signal<CancelRequested>((_, cancel, ctx) => ctx.Finish(new CardPaymentStopped(cancel.Reason)))),
            effects: e => e
                .Effect((EffectContext context, ICardCharges charges, StartCharge effect) =>
                        charges.Start(effect.Payment, context.Delivery.Id, context.Token),
                    answer: (_, id) => new ChargeStarted(id),
                    gaveUp: (_, failure) => new ChargeUnavailable(failure.Reason),
                    retry: Retry.Every(TimeSpan.FromSeconds(10), attempts: 5)));
}
```

Use `enter:` to issue one work item or `enterAll:` to issue a list. Omit both when entry has no work.

`Go` enters a step and issues its work. `Stay` stores new data for the current step and keeps its work and wait. It does not rerun entry. `Finish` stores the outcome. Handlers can read `ctx.UtcNow`.

`Go` and `Finish` skip the current step's work that is still pending. The run does not retry that work and does not decide a late answer to it. An attempt that already started can still finish, so the service still needs `context.Delivery.Id` to recognize a repeat. Move only when the step's work no longer matters, or keep the run in the step with `Stay` until the answer comes.

Use `when:` to guard a rule. The first matching rule wins. If no rule in the current step matches a signal, the engine tries the rules in `InEveryStep`.

`Ignore<T>` accepts a signal and stores its ID if it has one. The run also stores the ID when a handler returns `ctx.Ignore()` or when no rule matches its `when:` conditions. Send a new ID if you want the run to decide the signal again.

`IgnoreAnswer<T>` keeps the run in the same step and records that the work finished. The run does not retry that work after a restart. Use `final: true` for a step that has no move or finish rule.

Call `ctx.Finish(outcome)` in the handler that already knows the result. If a step needs to finish on entry and has no signal or work answer to handle, use `wait: _ => TimeSpan.Zero` with a `Wake` handler that finishes the run.

Only recorded work can deliver an answer. The run ref accepts the signal union. Use the same signal ID when you retry a delivery. A run returns `Duplicate` for an ID it has already stored. A signal without an ID can be decided again.

When a step issues a workflow signal on entry, use `delivered:` and `notDelivered:` to pass two cases of its answer type. Handle each with `Answer<T>` or `IgnoreAnswer<T>`. Use `WhenAnswer(work, status)` to test the acknowledgement.

Use `definition.FindRegisteredEffect<StartCharge>()` to find the registration for an exact effect type. It returns null if the type has no registration. Pass a `Type` when the type is known only at run time. Use `RegisteredEffects` to inspect all effects.

In a `gaveUp:` mapper, `failure.Error` gives the exception message if one is available. Otherwise it gives a short description of the reason. The engine keeps the last error in memory. Include the error in the finished outcome if it needs to survive a restart. If recovery finds the last allowed attempt still pending, the mapper gets `OutcomeUnknown` and an error that describes it.

## Host and start

Register the payload serializer with `WithCustomSerializer(PaymentSerializer.CreateSerializerDetails)`. Register the effect services and journal on the host. Add `WithStepWorkflow(CardPaymentWorkflow.Definition)`. Use `WithDurableEntityReminders` for local reminders.

```csharp
var run = CardPaymentWorkflow.Definition.Ref(system, runId);
await run.Start(new Charging(payment, 1), ct);
await run.Signal(new ChargePaid(), "charge-receipt-42", ct);
var outcome = await run.WaitForOutcome(ct);
```

A run starts once. Starting an existing finished run returns its stored outcome. Use `DurableFlow.Start` and `DurableFlow.Notify` to start runs and send signals from a stream. An entity can record a start or a signal with its own events. See [Starting a workflow from an entity](starting-a-workflow-from-an-entity.md).

## Read a run from outside

Use `GetStatusAsync(ct)` to read the current status once. The status reports `NotStarted`, `Running` or `Finished`. A running status gives the current step and its `NextWake` when it has a stored wake. The wake time comes from the reminder store. A finished status gives the outcome and `FinishedAt`.

`PendingWork` contains `StepPendingWork` values. Each shows the effect or signal and its current attempt. `NextTry` shows a scheduled retry. `LastError` shows the last failure from the current actor and is lost on restart.

Start reading `WatchStatusAsync(ct)` before you start a run to see its `NotStarted` snapshot. The stream yields the current snapshot first and queues later changes in order. The finished snapshot ends the stream. The stream also ends when you cancel it or stop reading. After the run actor restarts, it resumes from the current status. The sequence number can stay the same when a wake ends or a retry is scheduled without a journal write.

```csharp
await foreach (var snapshot in run.WatchStatusAsync(ct))
    await WriteStatusAsync(snapshot.State, ct);
```

Use `WaitForStatusAsync(until, ct)` to wait for the first matching snapshot. The predicate runs in your process and sees the current status first. Use `WaitForOutcome(ct)` to wait for just the finished outcome. Both waits can start before the run exists.

## Waits

Use `wait:` for a duration that counts from entry into the step. Use `wakeAt:` for a fixed date. The engine reads or computes the date from the step record when it plans entry. A date in the past is due at once. Declare a `Wake` rule with either kind of wait.

This step uses the date saved on its record.

```csharp
public sealed record WaitingForReview(DateTimeOffset ReviewAt);

var review = new StepWorkflow<WaitingForReview, NoMessage, NoMessage, CardFailedForGood>(
    new WorkflowName("payment-review"),
    steps => steps.Step<WaitingForReview>(
        wakeAt: step => step.ReviewAt,
        on: rules => rules.Wake((_, ctx) => ctx.Finish(new CardFailedForGood()))));
```

Give `WaitingForReview` a versioned manifest and include it in the serializer before hosting it.

A wait of zero or less is due at once. It uses the reminder store like any other wait.

The engine stores a reminder before it journals entry into the step. If the reminder store refuses the write, the decision fails. If the journal refuses the write, the extra reminder is stale. A wake checks the entry it belongs to and ignores a stale delivery. Leaving a wait stores the move or finish before trying to cancel the old reminder.

A work answer and the next wake share one decision. If the next reminder cannot be stored, the decision fails and the run retries the decision. If the process stops first, recovery can run the work again under its retry policy. Make the work safe to repeat.

The same order applies when an entity schedules or cancels a command. If a journal write or a cancel fails and the reminder still fires, the entity decides its scheduled command in its current state.

## After a restart

- The run loads its last step or finished outcome and the signal IDs it has stored.
- Pending work resumes under its retry policy.
- The reminder store supplies the current entry's stored wake time.

## Test a step

Use `StepScenario.For` to check the workflow and test its rules without a host.

```csharp
StepScenario.For(CardPaymentWorkflow.Definition)
    .Given(new WaitingToRetry("payment-42", 1))
    .WhenWake()
    .ThenMovedTo(new Charging("payment-42", 2))
    .ThenIssued(new StartCharge("payment-42"));
```

The host and the scenario check declared cases, signal coverage, effect registrations, answer coverage, and paths out of steps. The graph check reads compiled callbacks to find moves and check which steps are reachable from the first step. A callback reached through a runtime delegate is checked when it returns a decision. Native AOT skips the graph check. A move to an undeclared step fails when the decision runs.

Use `.Start` to check that an entity starts the workflow with the expected run ID and initial step.

```csharp
var invoice = new EntityDefinition<int, string, int>(
    new EntityTypeName("invoice"), _ => 0,
    (_, payment, ctx) => ctx.Then(CardPaymentWorkflow.Definition.Start(
        new WorkflowId(payment), new Charging(payment, 1))),
    (state, _) => state);

DeciderScenario.For(invoice)
    .When("payment-42")
    .Start(CardPaymentWorkflow.Definition, new WorkflowId("payment-42"), new Charging("payment-42", 1));
```

Use `DurableStepWorkflowTestKit` to run a workflow with a journal, reminders and a clock you control. This test sets the clock before the start and reads the first wake from the reminder store.

```csharp
using Akka.Actor;
using Akka.Durable;
using Akka.Durable.TestKit;
using Akka.Hosting;
using Akka.Reminders;
using Akka.Reminders.Storage;
using Xunit;

public sealed class PaymentClockSpecs : DurableStepWorkflowTestKit
{
    private static readonly StepWorkflow<WaitingToRetry, NoMessage, NoMessage, CardPaymentStopped> Workflow =
        new(new WorkflowName("payment-clock"), steps: steps => steps.Step<WaitingToRetry>(
            wait: _ => TimeSpan.FromDays(2),
            on: rules => rules.Wake((_, ctx) => ctx.Finish(new CardPaymentStopped("wait expired")))));

    private readonly InMemoryReminderStorage _store = new();

    protected override IReminderStorage CreateReminderStorage(ActorSystem system) => _store;

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider) =>
        builder.WithCustomSerializer(PaymentSerializer.CreateSerializerDetails).WithStepWorkflow(Workflow);

    [Fact]
    public async Task The_first_wake_uses_the_test_clock()
    {
        var start = UtcNow.AddDays(-1);
        var due = start.AddDays(2);
        AdvanceClockTo(start);

        var id = new WorkflowId("payment-42");
        var run = Workflow.Ref(Sys, id);
        await run.Start(new WaitingToRetry(id.Value, 1), AskCancellation());
        var reminder = Assert.Single(await _store.GetRemindersForEntityAsync(
            new ReminderEntity(Workflow.Name.Value, id.Value), ct: AskCancellation()));
        Assert.Equal(due, reminder.DueTimeUtc);

        DeliverReminder(reminder);
        Assert.Equal(new CardPaymentStopped("wait expired"), await run.WaitForOutcome(AskCancellation()));
    }
}
```

## Change a stored step

Keep the workflow name and record manifests stable as long as runs use them. Keep the field numbers of stored records stable. A new incompatible record needs a new manifest. A recovered run uses its stored step record and pending effects. Keep rules for those records until the old runs finish or you migrate the stored data.

Use `DurableSurface` to approve payload manifests and check them in CI. Observers receive `StepMoved` and `StepFinished` through `EventSaved`. They also receive `StepSignalIgnored` when the run stores the ID of an ignored signal. Work uses the same `WorkMoved` observations as entities.
