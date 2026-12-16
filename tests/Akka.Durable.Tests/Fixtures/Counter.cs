using Akka.Durable.Tests.Hosting;
using Akka.Actor;
using Akka.Serialization;
using Akka.Serialization.V2;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Akka.Durable.Tests.Fixtures;

using CounterContext = DecisionContext<CounterState, CounterCommand, CounterEvent>;
using CounterDecision = Decision<CounterCommand, CounterEvent>;

// A deliberately small entity whose commands each exercise one runtime behavior. Every type that can
// cross a serialization boundary (journal, snapshots, reminders, remoting, replies) is serializable,
// so hosted specs can run with serialize-messages on. Effects are journaled with the decision that issues them.

public interface ICounterProtocol;

[AkkaSerializable(Manifest = "counter-state-v1")]
public sealed record CounterState(
    [property: AkkaField(0)] int Count,
    [property: AkkaField(1)] bool Locked,
    [property: AkkaField(2)] IncrementViaService? Pending = null,
    [property: AkkaField(3)] string? LastGaveUp = null) : ICounterProtocol;

// Commands
[AkkaSerializable(Manifest = "counter-increment-v1")]
public sealed record Increment([property: AkkaField(0)] int By) : ICounterProtocol, IReplies<CounterCommand, Accepted>;

[AkkaSerializable(Manifest = "counter-get-count-v1", AllowEmpty = true)]
public sealed record GetCount : ICounterProtocol, IReplies<CounterCommand, CountIs>;

[AkkaSerializable(Manifest = "counter-noop-v1", AllowEmpty = true)]
public sealed record Noop : ICounterProtocol;

[AkkaSerializable(Manifest = "counter-unsupported-v1", AllowEmpty = true)]
public sealed record Unsupported : ICounterProtocol;

[AkkaSerializable(Manifest = "counter-lock-v1", AllowEmpty = true)]
public sealed record LockCounter : ICounterProtocol, IReplies<CounterCommand, Accepted>;

[AkkaSerializable(Manifest = "counter-unlock-v1", AllowEmpty = true)]
public sealed record UnlockCounter : ICounterProtocol, IReplies<CounterCommand, Accepted>;

[AkkaSerializable(Manifest = "counter-increment-and-record-v1")]
public sealed record IncrementAndRecord([property: AkkaField(0)] int By) : ICounterProtocol, IReplies<CounterCommand, Accepted>;

[AkkaSerializable(Manifest = "counter-increment-then-fail-v1")]
public sealed record IncrementThenFail([property: AkkaField(0)] int By) : ICounterProtocol, IReplies<CounterCommand, Accepted>;

[AkkaSerializable(Manifest = "counter-wait-for-gate-v1", AllowEmpty = true)]
public sealed record WaitForGate : ICounterProtocol, IReplies<CounterCommand, GateOpened>;

[AkkaSerializable(Manifest = "counter-wait-for-gate-timeout-v1")]
public sealed record WaitForGateWithTimeout([property: AkkaField(0)] TimeSpan Timeout) : ICounterProtocol, IReplies<CounterCommand, Accepted>;

[AkkaSerializable(Manifest = "counter-remind-later-v1")]
public sealed record RemindLater([property: AkkaField(0)] TimeSpan Delay) : ICounterProtocol;

[AkkaSerializable(Manifest = "counter-shutdown-v1", AllowEmpty = true)]
public sealed record Shutdown : ICounterProtocol, IReplies<CounterCommand, Accepted>;

/// <summary>Doubles <see cref="By"/> through a service. The request is kept in state until the outcome lands.</summary>
[AkkaSerializable(Manifest = "counter-increment-via-service-v1")]
public sealed record IncrementViaService([property: AkkaField(0)] int By, [property: AkkaField(1)] bool Wait)
    : ICounterProtocol, IReplies<CounterCommand, Accepted>;

/// <summary>Outcome of <see cref="Compute"/>: decided by the entity.</summary>
[AkkaSerializable(Manifest = "counter-computed-v1")]
public sealed record Computed([property: AkkaField(0)] IncrementViaService Request, [property: AkkaField(1)] int Value) : ICounterProtocol;

[AkkaSerializable(Manifest = "counter-explode-later-v1", AllowEmpty = true)]
public sealed record ExplodeLater : ICounterProtocol, IReplies<CounterCommand, Accepted>;

[AkkaSerializable(Manifest = "counter-no-handler-v1", AllowEmpty = true)]
public sealed record NoHandler([property: AkkaField(0)] string Note = "") : ICounterProtocol;

/// <summary>The give-up of <see cref="Compute"/>: the service increment got no answer.</summary>
[AkkaSerializable(Manifest = "counter-compute-gave-up-v2")]
public sealed record ComputeGaveUp(
    [property: AkkaField(0)] IncrementViaService Request,
    [property: AkkaField(1)] string Reason,
    [property: AkkaField(2)] int Attempts,
    [property: AkkaField(3)] string? Error = null) : ICounterProtocol;

/// <summary>The give-up of an effect other than <see cref="Compute"/>. <see cref="What"/> names it and its reason.</summary>
[AkkaSerializable(Manifest = "counter-effect-gave-up-v1")]
public sealed record EffectGaveUpNoted([property: AkkaField(0)] string What) : ICounterProtocol;

/// <summary>Issues an <see cref="Announcement"/>, whose handler has no answer, and replies at once.</summary>
[AkkaSerializable(Manifest = "counter-announce-v1")]
public sealed record Announce([property: AkkaField(0)] string Text) : ICounterProtocol, IReplies<CounterCommand, Accepted>;

[AkkaSerializable(Manifest = "counter-command-v1")]
public readonly union CounterCommand(
    Increment, GetCount, Noop, Unsupported, LockCounter, UnlockCounter,
    IncrementAndRecord, IncrementThenFail, WaitForGate, WaitForGateWithTimeout, RemindLater, Shutdown,
    IncrementViaService, ExplodeLater, NoHandler, Announce) : ICounterProtocol;

public readonly union CounterOutcome(
    Computed, ComputeGaveUp, EffectGaveUpNoted, CounterWorkFinished, ProbeAnswered, ProbeFailed,
    Doubled, DoubleFailed, GateFinished, WakeMailSent, EnumRead, GiveUpMailFailed);

[AkkaSerializable(Manifest = "counter-work-finished-v1")]
public sealed record CounterWorkFinished([property: AkkaField(0)] CounterCommand Request) : ICounterProtocol;

// Events
[AkkaSerializable(Manifest = "counter-incremented-v1")]
public sealed record Incremented([property: AkkaField(0)] int By) : ICounterProtocol;

[AkkaSerializable(Manifest = "counter-locked-v1", AllowEmpty = true)]
public sealed record CounterLocked : ICounterProtocol;

[AkkaSerializable(Manifest = "counter-unlocked-v1", AllowEmpty = true)]
public sealed record CounterUnlocked : ICounterProtocol;

[AkkaSerializable(Manifest = "counter-service-increment-started-v1")]
public sealed record ServiceIncrementStarted([property: AkkaField(0)] IncrementViaService Request) : ICounterProtocol;

[AkkaSerializable(Manifest = "counter-service-increment-finished-v1")]
public sealed record ServiceIncrementFinished([property: AkkaField(0)] int Value) : ICounterProtocol;

/// <summary>An effect gave up. A service increment that gave up is no longer pending.</summary>
[AkkaSerializable(Manifest = "counter-gave-up-noted-v1")]
public sealed record GaveUpNoted(
    [property: AkkaField(0)] string What,
    [property: AkkaField(1)] bool EndsServiceIncrement) : ICounterProtocol;

[AkkaSerializable(Manifest = "counter-event-v1")]
public readonly union CounterEvent(
    Incremented, CounterLocked, CounterUnlocked, ServiceIncrementStarted, ServiceIncrementFinished, GaveUpNoted)
    : ICounterProtocol;

// Replies (application-defined; no entity-wide response union required)
[AkkaSerializable(Manifest = "counter-accepted-v1", AllowEmpty = true)]
public sealed record Accepted : ICounterProtocol;

[AkkaSerializable(Manifest = "counter-count-is-v1")]
public sealed record CountIs([property: AkkaField(0)] int Count) : ICounterProtocol;

[AkkaSerializable(Manifest = "counter-gate-opened-v1", AllowEmpty = true)]
public sealed record GateOpened : ICounterProtocol;

// Effects. Plain data handed to the registered effect handler. Journaled with the decision that issues them, so each
// is serializable. The definition maps results and failures to outcomes.

[AkkaSerializable(Manifest = "counter-compute-v1")]
public sealed record Compute([property: AkkaField(0)] IncrementViaService Request) : ICounterProtocol;

[AkkaSerializable(Manifest = "counter-explode-v1", AllowEmpty = true)]
public sealed record Explode : ICounterProtocol;

/// <summary>No handler is registered for it.</summary>
[AkkaSerializable(Manifest = "counter-unregistered-v1")]
public sealed record Unregistered([property: AkkaField(0)] string Note) : ICounterProtocol;

/// <summary>Its handler has no answer: it is acknowledged when the handler returns.</summary>
[AkkaSerializable(Manifest = "counter-announcement-v1")]
public sealed record Announcement([property: AkkaField(0)] string Text) : ICounterProtocol;

[AkkaSerializer<ICounterProtocol>("counter-test", 22599)]
public sealed partial class CounterSerializer : AkkaSerializer;

public static class Counter
{
    public static readonly EntityTypeName TypeName = new("counter");

    public static readonly EntityDefinition<CounterState, CounterCommand, CounterEvent, CounterOutcome> Definition =
        CreateDefinition();

    internal static EntityDefinition<CounterState, CounterCommand, CounterEvent, CounterOutcome> CreateDefinition(
        Func<EffectBuilder<CounterState, CounterOutcome>, EffectBuilder<CounterState, CounterOutcome>>? effects = null,
        bool registerCompute = true) =>
        new(TypeName, _ => new CounterState(0, false), Decide, OnOutcome, Evolve,
            effects: builder =>
            {
                if (registerCompute)
                    builder = builder
                        .Effect((EffectContext context, IComputeService service, Compute e) => service.Compute(e.Request, context.Delivery, context.Token),
                            answer: (e, result) => new Computed(e.Request, result),
                            gaveUp: (e, failure) => new ComputeGaveUp(e.Request, failure.Reason.ToString(), failure.Delivery.Attempt, failure.Error), retry: Retry.Once);
                builder = builder
                    .Effect((EffectContext context, ScopedRecorder recorder, IncrementAndRecord e) => recorder.RecordAsync($"run:{e.By}", context.Token),
                        answer: e => new CounterWorkFinished(e), gaveUp: (e, _) => new CounterWorkFinished(e), retry: Retry.Once)
                    .Effect((EffectContext context, ComputeService service, IncrementThenFail _) => service.Fail(),
                        answer: e => new CounterWorkFinished(e), gaveUp: (e, _) => new CounterWorkFinished(e), retry: Retry.Once)
                    .Effect((EffectContext context, Gate gate, WaitForGate _) => gate.WaitAsync(context.Token), answer: e => new CounterWorkFinished(e))
                    .Effect((EffectContext context, Gate gate, WaitForGateWithTimeout _) => gate.WaitAsync(context.Token),
                        answer: e => new CounterWorkFinished(e), gaveUp: (e, _) => new CounterWorkFinished(e), retry: Retry.Once)
                    .Effect((EffectContext context, ComputeService service, Explode _) => service.Fail(),
                        gaveUp: (_, _) => new EffectGaveUpNoted("explode:gave up"), retry: Retry.Once)
                    .Effect((EffectContext context, ComputeService service, Announcement e) => service.Announce(e.Text, context.Delivery, context.Token));
                return effects is null ? builder : effects(builder);
            });

    internal static EntityDefinition<CounterState, CounterCommand, CounterEvent, CounterOutcome> WithComputeRetry(
        this EntityDefinition<CounterState, CounterCommand, CounterEvent, CounterOutcome> definition, RetryPolicy policy) =>
        definition with { Effects = definition.Effects.SetItem(typeof(Compute), definition.Effects[typeof(Compute)] with { Retry = policy }) };

    public static WorkItem Compute(IncrementViaService request) => Work.Issue(new Compute(request));

    private static CounterDecision OnComputed(CounterState state, int result, IncrementViaService request, CounterContext ctx) =>
        Equals(state.Pending, request)
            ? ctx.Persist(new ServiceIncrementFinished(result)).Reply(request, new Accepted()).UnstashAll()
            : ctx.Ignore();

    private static CounterDecision ComputeFailed(CounterState state, IncrementViaService request, CounterContext ctx) =>
        Equals(state.Pending, request)
            ? ctx.Persist(new GaveUpNoted("compute:gave up", EndsServiceIncrement: true)).Reply(request, new Accepted()).UnstashAll()
            : ctx.Ignore();

    private static CounterDecision RecordCompleted(CounterState state, IncrementAndRecord request, CounterContext ctx) =>
        ctx.None().Reply(request, new Accepted());

    private static CounterDecision RecordFailed(CounterState state, IncrementThenFail request, CounterContext ctx) =>
        ctx.Persist(new GaveUpNoted("record:gave up", EndsServiceIncrement: false)).Reply(request, new Accepted());

    private static CounterDecision GateCompleted(CounterState state, WaitForGate request, CounterContext ctx) =>
        ctx.None().Reply(request, new GateOpened());

    private static CounterDecision TimedGateCompleted(CounterState state, WaitForGateWithTimeout request, CounterContext ctx) =>
        ctx.None().Reply(request, new Accepted());

    public static Decision<CounterCommand, CounterEvent> Decide(
        CounterState state, CounterCommand command, CounterContext ctx) =>
        command switch
        {
            Increment when state.Locked => ctx.Stash(),
            Increment c => ctx.Persist(new Incremented(c.By)).Reply(c, new Accepted()),

            GetCount c => ctx.None().Reply(c, new CountIs(state.Count)),
            Noop => ctx.Ignore(),
            Unsupported => ctx.Unhandled(),

            LockCounter c => ctx.Persist(new CounterLocked()).Reply(c, new Accepted()),
            UnlockCounter c => ctx.Persist(new CounterUnlocked()).UnstashAll().Reply(c, new Accepted()),

            IncrementAndRecord c => ctx.Persist(new Incremented(c.By)).Then(Work.Issue(c)),
            IncrementThenFail c => ctx.Persist(new Incremented(c.By)).Then(Work.Issue(c)),
            WaitForGate c => ctx.Then(Work.Issue(c)),
            WaitForGateWithTimeout c => ctx.Then(Work.Issue(c)),
            RemindLater r => ctx.None().Schedule("tick", r.Delay, new Increment(1)),

            Shutdown c => ctx.None().Reply(c, new Accepted()).Stop(),

            // One service increment at a time: the state records the request, the handler answers with Computed.
            IncrementViaService when state.Pending is not null => ctx.Stash(),
            IncrementViaService c => ctx.Persist(new ServiceIncrementStarted(c)).Then(Compute(c)),
            ExplodeLater c => ctx.None().Then(Work.Issue(new Explode())).Reply(c, new Accepted()),
            NoHandler c => ctx.None().Then(Work.Issue<object>(new Unregistered(c.Note))),
            Announce c => ctx.None().Then(Work.Issue(new Announcement(c.Text))).Reply(c, new Accepted()),
        };

    public static CounterDecision OnOutcome(CounterState state, CounterOutcome outcome, CounterContext ctx) =>
        outcome switch
        {
            CounterWorkFinished { Request: var request } => request switch
            {
                IncrementAndRecord c => RecordCompleted(state, c, ctx),
                IncrementThenFail c => RecordFailed(state, c, ctx),
                WaitForGate c => GateCompleted(state, c, ctx),
                WaitForGateWithTimeout c => TimedGateCompleted(state, c, ctx),
                _ => ctx.Unhandled(),
            },
            Computed c => OnComputed(state, c.Value, c.Request, ctx),
            ComputeGaveUp c => ComputeFailed(state, c.Request, ctx),
            EffectGaveUpNoted n => ctx.Persist(new GaveUpNoted(n.What, EndsServiceIncrement: false)),
            _ => ctx.Unhandled(),
        };

    public static CounterState Evolve(CounterState state, CounterEvent @event) =>
        @event switch
        {
            Incremented e => state with { Count = state.Count + e.By },
            CounterLocked => state with { Locked = true },
            CounterUnlocked => state with { Locked = false },
            ServiceIncrementStarted e => state with { Pending = e.Request },
            ServiceIncrementFinished e => state with { Count = state.Count + e.Value, Pending = null },
            GaveUpNoted e => state with
            {
                LastGaveUp = e.What,
                Pending = e.EndsServiceIncrement ? null : state.Pending,
            },
        };
}

public interface IComputeService
{
    Task<int> Compute(IncrementViaService request, WorkDelivery delivery, CancellationToken cancellationToken);
}

public sealed class ComputeService(Gate gate, ScopedRecorder recorder) : IComputeService
{
    public async Task<int> Compute(IncrementViaService request, WorkDelivery delivery, CancellationToken cancellationToken)
    {
        await recorder.RecordAsync($"compute:{request.By}", cancellationToken);
        if (request.Wait) await gate.WaitAsync(cancellationToken);
        return request.By * 2;
    }

    public Task Fail() => throw new InvalidOperationException("boom");

    public Task Announce(string text, WorkDelivery delivery, CancellationToken cancellationToken) =>
        recorder.RecordAsync($"announce:{text}:{delivery.Id}:{delivery.Attempt}", cancellationToken);
}

public static class CounterServices
{
    public static IServiceCollection AddCounterServices(this IServiceCollection services)
    {
        services.TryAddSingleton<EffectRecorder>();
        services.TryAddSingleton<Gate>();
        services.TryAddScoped<ScopedRecorder>();
        services.TryAddScoped<ComputeService>();
        services.TryAddScoped<IComputeService>(provider => provider.GetRequiredService<ComputeService>());
        return services;
    }
}
