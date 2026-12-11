# Step workflows

Part of the [Akka.Durable guide](../README.md#guide).

A run has one current step. The step is a record that holds the data the run needs at that point. Use a union for the steps, a separate union for outside signals, and another for work answers. Use `NoMessage` for a protocol with no cases.

The journal stores the step record when the run moves, the work it issues on entry, and the outcome when it finishes. Work delivery uses the entity engine. Recovery loads the stored work. If you change an entry function, the change applies the next time a run enters that step.

## Define a workflow

Declare the initial step first. Give each payload record a serializer and an explicit manifest, such as `charging-v1`. The example omits those declarations to show the flow.

```csharp
public readonly union PaymentStep(Charging, WaitingToRetry);
public sealed record Charging(string Payment, int Attempt);
public sealed record WaitingToRetry(string Payment, int Attempt);

public readonly union PaymentSignal(ChargePaid, ChargeDeclined, CancelRequested);
public readonly union PaymentAnswer(ChargeStarted, ChargeUnavailable);
public readonly union PaymentOutcome(CardPaid, CardFailedForGood, CardPaymentStopped);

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

`Go` enters a step and issues its work. `Stay` stores new data for the current step and keeps its work and wait. It does not rerun entry. `Finish` stores the outcome. Handlers can read `ctx.UtcNow`.

Use `when:` to guard a rule. The first matching rule wins. If no rule in the current step matches a signal, the engine tries the rules in `InEveryStep`.

`Ignore<T>` accepts a signal without a journal write. `IgnoreAnswer<T>` keeps the run in the same step and records that the work finished. The run does not retry that work after a restart. Use `final: true` for a step that has no move or finish rule.

Only registered work can deliver an answer. The run ref accepts the signal union. Use the same signal ID when you retry a delivery. A run remembers each ID that caused a move, update or finish. If the rule ignored a signal, its ID can be used again.

## Host and start

Register the payload serializers, effect services, journal and reminders on the host. Add `WithStepWorkflow(CardPaymentWorkflow.Definition)`. Use `WithDurableEntityReminders` for local reminders.

```csharp
var run = CardPaymentWorkflow.Definition.Ref(system, runId);
await run.Start(new Charging(payment, 1), ct);
await run.Signal(new ChargePaid(), "charge-receipt-42", ct);
var outcome = await run.WaitForOutcome(ct);
```

A run starts once. Starting an existing finished run returns its stored outcome. Use `DurableFlow.Start` and `DurableFlow.Notify` to start runs and send signals from a stream. Read the current step and outcome with `GetStatus`. An entity can record a start or a signal with its own events. See [Starting a workflow from an entity](starting-a-workflow-from-an-entity.md).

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

Use `DurableStepWorkflowTestKit` to run the definition with a journal, reminders and a clock you control. Use `DurableSurface` to approve payload manifests and check them in CI. Observers receive `StepMoved` and `StepFinished` through `EventSaved`. Work uses the same `WorkMoved` observations as entities.
