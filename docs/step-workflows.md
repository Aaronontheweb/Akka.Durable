# Step workflows

Part of the [Akka.Durable guide](../README.md#guide).

A run has one current step. The step is a record that holds the data the run needs at that point. Use a union for the steps, a separate union for outside signals, and another for work answers. Use `NoMessage` for a protocol with no cases.

The journal stores the step record when the run moves, the work it issues on entry, and the outcome when it finishes. Work delivery uses the entity engine. Recovery loads the stored work. If you change an entry function, the change applies the next time a run enters that step.

## Define a workflow

Declare the initial step first. The host and `StepScenario.For` reject stored types without an explicit manifest ending in `-v1`. The host also checks that Akka can serialize them.

```csharp
using Akka.Durable;
using Akka.Serialization;
using Akka.Serialization.V2;

public interface IPaymentPayload;

[AkkaSerializer<IPaymentPayload>("card-payment", 23001)]
public sealed partial class PaymentSerializer : AkkaSerializer
{
    public static partial SerializerDetails CreateSerializerDetails(Akka.Actor.ExtendedActorSystem system);
}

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
                .Effect((ICardCharges charges, StartCharge effect) =>
                        charges.Start(effect.Payment, Durable.Delivery.Id, Durable.Token),
                    answer: (_, id) => new ChargeStarted(id),
                    gaveUp: (_, failure) => new ChargeUnavailable(failure.Reason),
                    retry: Retry.Every(TimeSpan.FromSeconds(10), attempts: 5)));
}
```

Use `enter:` to issue one work item or `enterAll:` to issue a list. Omit both when entry has no work.

`Go` enters a step and issues its work. `Stay` stores new data for the current step and keeps its work and wait. It does not rerun entry. `Finish` stores the outcome. Handlers can read `ctx.UtcNow`.

Use `when:` to guard a rule. The first matching rule wins. If no rule in the current step matches a signal, the engine tries the rules in `InEveryStep`.

`Ignore<T>` accepts a signal without a journal write. `IgnoreAnswer<T>` keeps the run in the same step and records that the work finished. The run does not retry that work after a restart. Use `final: true` for a step that has no move or finish rule.

Call `ctx.Finish(outcome)` in the handler that already knows the result. If a step needs to finish on entry and has no signal or work answer to handle, use `wait: _ => TimeSpan.Zero` with a `Wake` handler that finishes the run.

Only recorded work can deliver an answer. The run ref accepts the signal union. Use the same signal ID when you retry a delivery. A run remembers each ID that caused a move, update or finish. If the rule ignored a signal, its ID can be used again.

When a step issues a workflow signal on entry, use `delivered:` and `notDelivered:` to pass two cases of its answer type. Handle each with `Answer<T>` or `IgnoreAnswer<T>`. Use `WhenAnswer(work, status)` to test the acknowledgement.

Use `definition.FindRegisteredEffect<StartCharge>()` to find the registration for an exact effect type. It returns null if the type has no registration. Use `RegisteredEffects` to inspect all effects.

In a `gaveUp:` mapper, `failure.Error` holds the exception message when the last live attempt exhausts its retries. Pass it to the answer if a step needs it. Include it in the finished outcome if it needs to survive a restart. The engine keeps the message in memory until the decision commits. If the actor stops before that write and recovery finds the last allowed attempt still pending, the mapper gets `OutcomeUnknown` and a null error. The error is also null when an attempt times out, a guard rejects it or a deadline expires.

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

Start reading `WatchStatusAsync(ct)` before you start a run to see its `NotStarted` snapshot. The stream yields the current snapshot first and queues later changes in order. The finished snapshot ends the stream. The stream also ends when you cancel it or stop reading. After the run actor restarts, it resumes from the current status. The sequence number can stay the same when a wake ends without a journal write.

```csharp
await foreach (var snapshot in run.WatchStatusAsync(ct))
    await WriteStatusAsync(snapshot.State, ct);
```

Use `WaitForStatusAsync(until, ct)` to wait for the first matching snapshot. The predicate runs in your process and sees the current status first. Use `WaitForOutcome(ct)` to wait for just the finished outcome. Both waits can start before the run exists.

## Waits

A step can compute a delay from its record. The engine stores a reminder before it journals entry into the step. If the reminder store refuses the write, the decision fails. If the journal refuses the write, the extra reminder is stale. A wake checks the entry it belongs to and ignores a stale delivery. Leaving a wait stores the move or finish before trying to cancel the old reminder.

The same order applies when an entity schedules or cancels a command. If a journal write or a cancel fails and the reminder still fires, the entity decides its scheduled command in its current state.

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

Use `DurableSurface` to approve payload manifests and check them in CI. Observers receive `StepMoved` and `StepFinished` through `EventSaved`. Work uses the same `WorkMoved` observations as entities.
