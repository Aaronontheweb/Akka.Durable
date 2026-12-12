using Akka.Actor;
using Akka.Serialization;
using Akka.Serialization.V2;
using Akka.Durable;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using StepRun = Akka.Durable.StepWorkflowRunRef<SmokeStep, SmokeStepSignal, SmokeStepOutcome>;

var command = new Calculate(3);

var context = new DecisionContext<int, Command, Event>(
    new EntityId("smoke"), new EntityTypeName("aot"), DateTimeOffset.UnixEpoch);

Decision<Command, Event> reply = context.Persist(new Added(3)).Reply(command, new Answer(3));
if (reply is not Handled<Command, Event> { Events.Length: 1, Effects: [ReplyEffect { Response: Reply { Value: Answer { Value: 3 } } }] })
    throw new InvalidOperationException("Typed reply construction failed.");

if (context.Fail("request rejected") is not Handled<Command, Event> { Effects: [FailEffect { Reason: "request rejected" }] })
    throw new InvalidOperationException("Ask failure construction failed.");

var definition = new EntityDefinition<int, Command, Event, Outcome>(new EntityTypeName("aot"), _ => 0,
    (_, cmd, ctx) => cmd switch
    {
        Calculate request => ctx.Then(Work.Issue(new Compute(request.Value, SmokeMode.Calculate))),
    },
    (_, outcome, ctx) => outcome switch
    {
        Calculated completed => ctx.Persist(new Added(completed.Value)),
        CalculationFailed => ctx.Ignore(),
    }, (_, evt) => evt is Added added ? added.Value : 0,
    effects: effects => effects
        .Effect((Calculator service, Compute e) => service.CalculateAsync(e.Value, e.Mode, Durable.Token),
            answer: (_, result) => new Calculated(result), gaveUp: (_, _) => new CalculationFailed(), retry: Retry.Once));
var issued = definition.Decide(0, command, context);
var work = issued.WorkItems().Single();

var target = new EntityDefinition<int, Command, Event>(new EntityTypeName("target"), _ => 0,
    (_, _, ctx) => ctx.Ignore(), (state, _) => state);
Decision<Command, Event> asked = context.Then(target.At(new EntityId("other")).Ask(new Calculate(1)));
ReplyCommand.Validate([ReplyCommand<Command>.FindProblems()]);
if (asked.WorkItems().Single().Inspect() is not StoredAsk { Command: Command { Value: Calculate { Value: 1 } } })
    throw new InvalidOperationException("Durable ask construction failed.");

var services = new ServiceCollection().AddLogging().AddSingleton<Calculator>()
    .AddDurableEntities().AddDurableEntityRecoveryHealthCheck();
using var provider = services.BuildServiceProvider();
var health = await provider.GetRequiredService<HealthCheckService>().CheckHealthAsync();
if (health.Entries["akka-durable-entity-recovery"].Status != HealthStatus.Healthy)
    throw new InvalidOperationException("The recovery health check failed with no entities in backoff.");
var stored = (StoredEffect)work.Inspect();
if (stored.Effect is not Compute { Value: 3, Mode: SmokeMode.Calculate })
    throw new InvalidOperationException("The stored work lost the effect record.");
if (WorkValues.Decode(WorkValues.Encode(SmokeMode.Calculate)) is not SmokeMode.Calculate)
    throw new InvalidOperationException("The framework enum codec lost a value.");

var delivery = new WorkDelivery("smoke", 1);
var effectContext = new EffectContext(null!, delivery, CancellationToken.None, null);
var effect = definition.EffectFor(stored.Effect.GetType());
var result = await Durable.Invoke(effectContext, () => effect.Invoke(stored.Effect, provider, effectContext));
var completed = effect.Answer!(stored.Effect, result);
if (definition.DecideOutcome(0, completed, context with { Work = delivery }) is not
    Handled<Command, Event> { Events: [{ Value: Added { Value: 3 } }] })
    throw new InvalidOperationException("Effect dispatch or answer mapping failed.");

var workflowId = new WorkflowId("smoke");
StepWorkflow<SmokeStep, SmokeStepSignal, SmokeStepFailure, SmokeStepOutcome> steps =
    new(new WorkflowName("aot-step"),
        steps: flow => flow.Step<SmokeInitial>(on: on => on.Signal<SmokeAdvance>((step, _, ctx) => ctx.Go(new SmokeWait(step.Value))))
            .Step<SmokeWait>(wait: _ => TimeSpan.FromMinutes(1), enter: _ => Work.Issue(new SmokeFail()), on: on => on
                .Ignore<SmokeAdvance>()
                .Answer<SmokeStepFailure>((step, failure, ctx) => ctx.Finish(new SmokeFinished(step.Value, failure.Error)))
                .Wake((step, ctx) => ctx.Finish(new SmokeFinished(step.Value)))),
        effects: e => e.Effect((Calculator service, SmokeFail _) => service.FailAsync(),
            gaveUp: (_, failure) => new SmokeStepFailure(failure.Error), retry: Retry.Once));

steps.Validate(provider, EffectNames.ExplicitManifest);
var engine = steps.Engine;
var firstStep = steps.StepCase(new SmokeInitial(6));
engine.RequireInitial(firstStep);
var entered = StepRunState.Empty.Apply(new StepMoved(firstStep, Guid.NewGuid(), null));
var move = engine.Signal(entered.Step!, steps.SignalCase(new SmokeAdvance()), new StepContext(DateTimeOffset.UnixEpoch));
if (move is not { Kind: StepDecisionKind.Go, Value: SmokeWait { Value: 6 } } ||
    engine.Enter(move.Value).Wait is not { } wait)
    throw new InvalidOperationException("The signal did not enter the waiting step.");

var waiting = entered.Apply(new StepMoved(move.Value, Guid.NewGuid(), "advance"));
var finished = engine.Wake(waiting.Step!, new StepContext(DateTimeOffset.UnixEpoch + wait));
if (finished is not { Kind: StepDecisionKind.Finish, Value: SmokeFinished { Value: 6 } } ||
    steps.PackOutcome(finished.Value) is not SmokeStepOutcome { Value: SmokeFinished { Value: 6 } })
    throw new InvalidOperationException("The wake did not finish the step workflow.");

var storedSignal = (StoredSignal)steps.Of(workflowId).Signal(new SmokeAdvance(),
    delivered: new Calculated(6), notDelivered: new CalculationFailed(),
    whenNotStarted: SignalWhenNotStarted.Acknowledge).Inspect();
var accepted = storedSignal.OutcomeFor(WorkflowSignalStatus.Accepted);
var closed = storedSignal.OutcomeFor(WorkflowSignalStatus.Closed);
if (definition.ConvertSignalOutcome(accepted.Value!, accepted.Argument) is not Outcome { Value: Calculated { Value: 6 } } ||
    definition.ConvertSignalOutcome(closed.Value!, closed.Argument) is not Outcome { Value: CalculationFailed })
    throw new InvalidOperationException("The signal acknowledgement did not select the correct entity outcome.");

using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(15));
var ct = limit.Token;
var failedEffect = new SmokeFail();
var registered = steps.Effects[typeof(SmokeFail)];
var stepDelivery = new WorkDelivery("step-smoke", 1);
var stepEffectContext = new EffectContext(null!, stepDelivery, ct, null);
object gaveUp;
try
{
    await Durable.Invoke(stepEffectContext, () => registered.Invoke(failedEffect, provider, stepEffectContext));
    throw new InvalidOperationException("The smoke service should fail.");
}
catch (InvalidOperationException error) when (error.Message == "smoke effect failed")
{
    gaveUp = registered.GaveUp!(failedEffect,
        new WorkGaveUp(WorkGiveUpReason.RetriesExhausted, DateTimeOffset.UnixEpoch, stepDelivery) { Error = error.Message });
}
var failedStep = engine.Answer(waiting.Step!, gaveUp, new StepContext(DateTimeOffset.UnixEpoch));
if (failedStep is not { Kind: StepDecisionKind.Finish, Value: SmokeFinished { Error: "smoke effect failed" } failedOutcome })
    throw new InvalidOperationException("The step handler did not receive the give-up error.");

// Drive the same watch stream and mapper as a run ref with snapshots from a local source.
var snapshots = StepRun.WatchSnapshots(workflowId, sink =>
{
    sink.Offer(new EntityStateReply(new StepRunView(null, null, null), 0));
    sink.Offer(new EntityStateReply(new StepRunView(firstStep, null, null), 1));
    sink.Offer(new EntityStateReply(new StepRunView(waiting.Step, null, DateTimeOffset.UnixEpoch + wait), 2));
    sink.Offer(new EntityStateReply(new StepRunView(waiting.Step, new RunFinished(failedOutcome, DateTimeOffset.UnixEpoch), null), 3));
    return () => sink.Stopped();
}, reply => StepRun.Read(reply, step => step switch
{
    SmokeInitial initial => initial,
    SmokeWait pause => pause,
    _ => throw new InvalidOperationException("Unexpected smoke step."),
}, value => (SmokeStepOutcome)steps.PackOutcome(value)), ct);
await using var watch = snapshots.GetAsyncEnumerator(ct);
if (!await watch.MoveNextAsync() || watch.Current.State.State != WorkflowRunState.NotStarted)
    throw new InvalidOperationException("The watch did not see the unstarted run.");
if (!await watch.MoveNextAsync() || watch.Current.State.Step.Value is not SmokeInitial { Value: 6 } ||
    !await watch.MoveNextAsync() || watch.Current.State is not { Step.Value: SmokeWait { Value: 6 }, NextWake: not null } ||
    !await watch.MoveNextAsync() || watch.Current.State is not
        { State: WorkflowRunState.Finished, Outcome.Value: SmokeFinished { Value: 6, Error: "smoke effect failed" } } ||
    await watch.MoveNextAsync())
    throw new InvalidOperationException("The watch did not see the start, move and finished outcome with the give-up error.");

Console.WriteLine("Native AOT smoke passed for entity replies, recorded work, recovery health, step decisions, signal acknowledgements and status watching.");

public sealed record Calculate(int Value) : IReplies<Command, Reply>;
public readonly union Command(Calculate);
public readonly union Outcome(Calculated, CalculationFailed);
public sealed record Compute(int Value, SmokeMode Mode);
public sealed record Calculated(int Value);
public sealed record CalculationFailed;
public sealed record Added(int Value);
public readonly union Event(Added);
public sealed record Answer(int Value);
public sealed record Rejected(string Reason);
public readonly union Reply(Answer, Rejected);
public enum SmokeMode { Calculate = -3 }

public sealed class Calculator
{
    public Task<int> CalculateAsync(int value, SmokeMode mode, CancellationToken ct) =>
        Task.FromResult(mode == SmokeMode.Calculate ? value : -1);

    public Task FailAsync() => Task.FromException(new InvalidOperationException("smoke effect failed"));
}

public interface ISmokeStepProtocol;
public readonly union SmokeStep(SmokeInitial, SmokeWait);
public readonly union SmokeStepSignal(SmokeAdvance);
public readonly union SmokeStepOutcome(SmokeFinished);

[AkkaSerializable(Manifest = "smoke-step-initial-v1")]
public sealed record SmokeInitial([property: AkkaField(0)] int Value) : ISmokeStepProtocol;

[AkkaSerializable(Manifest = "smoke-step-wait-v1")]
public sealed record SmokeWait([property: AkkaField(0)] int Value) : ISmokeStepProtocol;

[AkkaSerializable(Manifest = "smoke-step-advance-v1", AllowEmpty = true)]
public sealed record SmokeAdvance : ISmokeStepProtocol;

[AkkaSerializable(Manifest = "smoke-step-finished-with-error-v1")]
public sealed record SmokeFinished(
    [property: AkkaField(0)] int Value, [property: AkkaField(1)] string? Error = null) : ISmokeStepProtocol;

[AkkaSerializable(Manifest = "smoke-fail-effect-v1", AllowEmpty = true)]
public sealed record SmokeFail : ISmokeStepProtocol;

[AkkaSerializable(Manifest = "smoke-step-failure-v1")]
public sealed record SmokeStepFailure([property: AkkaField(0)] string? Error) : ISmokeStepProtocol;

[AkkaSerializer<ISmokeStepProtocol>("aot-step-smoke", 22742)]
public sealed partial class SmokeStepSerializer : AkkaSerializer;
