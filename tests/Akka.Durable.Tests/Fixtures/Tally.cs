using Akka.Actor;
using Akka.Serialization;
using Akka.Serialization.V2;

namespace Akka.Durable.Tests.Fixtures;

using TallyContext = DecisionContext<TallyState, TallyCommand, TallyEvent>;

// A tally asks a counter to increment and uses a continuation to ask for its count.

public interface ITallyProtocol;

[AkkaSerializable(Manifest = "tally-state-v1")]
public sealed record TallyState(
    [property: AkkaField(0)] StartTally? Pending,
    [property: AkkaField(1)] int? Result) : ITallyProtocol;

[AkkaSerializable(Manifest = "tally-start-v1")]
public sealed record StartTally([property: AkkaField(0)] string Counter, [property: AkkaField(1)] int By)
    : ITallyProtocol, IReplies<TallyCommand, TallyDone>;

/// <summary>The counter accepted the increment. Wraps the counter's <see cref="Accepted"/> reply.</summary>
[AkkaSerializable(Manifest = "tally-counter-accepted-v1", AllowEmpty = true)]
public sealed record CounterAccepted : ITallyProtocol;

/// <summary>The counter reported its count. Wraps the counter's <see cref="CountIs"/> reply.</summary>
[AkkaSerializable(Manifest = "tally-counter-counted-v1")]
public sealed record CounterCounted([property: AkkaField(0)] int Count) : ITallyProtocol;

[AkkaSerializable(Manifest = "tally-increment-counter-v1")]
public sealed record IncrementCounter([property: AkkaField(0)] string Counter, [property: AkkaField(1)] int By) : ITallyProtocol;

[AkkaSerializable(Manifest = "tally-read-counter-v1")]
public sealed record ReadCounter([property: AkkaField(0)] string Counter) : ITallyProtocol;

[AkkaSerializable(Manifest = "tally-counter-incremented-v1", AllowEmpty = true)]
public sealed record CounterIncremented : ITallyProtocol;

[AkkaSerializable(Manifest = "tally-counter-unavailable-v1", AllowEmpty = true)]
public sealed record CounterUnavailable : ITallyProtocol;

[AkkaSerializable(Manifest = "tally-counter-read-v1")]
public sealed record CounterRead([property: AkkaField(0)] int Count) : ITallyProtocol;
[AkkaSerializable(Manifest = "tally-command-v1")]
public readonly union TallyCommand(StartTally, CounterAccepted, CounterCounted) : ITallyProtocol;
public readonly union TallyOutcome(CounterIncremented, CounterUnavailable, CounterRead);

[AkkaSerializable(Manifest = "tally-started-v1")]
public sealed record TallyStarted([property: AkkaField(0)] StartTally Request) : ITallyProtocol;

[AkkaSerializable(Manifest = "tally-finished-v1")]
public sealed record TallyFinished([property: AkkaField(0)] int Count) : ITallyProtocol;

[AkkaSerializable(Manifest = "tally-event-v1")]
public readonly union TallyEvent(TallyStarted, TallyFinished) : ITallyProtocol;

[AkkaSerializable(Manifest = "tally-done-v1")]
public sealed record TallyDone([property: AkkaField(0)] int Count) : ITallyProtocol;

[AkkaSerializer<ITallyProtocol>("tally-test", 22598)]
public sealed partial class TallySerializer : AkkaSerializer
{
    public static partial SerializerDetails CreateSerializerDetails(ExtendedActorSystem system);
}

public static class Tally
{
    public static readonly EntityTypeName TypeName = new("tally");

    public static readonly EntityDefinition<TallyState, TallyCommand, TallyEvent, TallyOutcome> Definition =
        new EntityDefinition<TallyState, TallyCommand, TallyEvent, TallyOutcome>(TypeName, _ => new TallyState(null, null), Decide, OnOutcome, Evolve,
            effects: effects => effects
                .Effect((EffectContext target, IncrementCounter e) =>
                        target.Ask(Counter.Definition.At(new EntityId(e.Counter)), new Increment(e.By)),
                    answer: (_, _) => new CounterIncremented(), gaveUp: (_, _) => new CounterUnavailable(), retry: Retry.Once)
                .Effect((EffectContext target, ReadCounter e) => target.Ask(Counter.Definition.At(new EntityId(e.Counter)), new GetCount()),
                    answer: (_, count) => new CounterRead(count.Count)))
        .Accepts<Accepted>(_ => new CounterAccepted())
        .Accepts<CountIs>(count => new CounterCounted(count.Count));

    public static Decision<TallyCommand, TallyEvent> Decide(TallyState state, TallyCommand command, TallyContext ctx) =>
        (state, command) switch
        {
            ({ Pending: null, Result: null }, StartTally s) => ctx.Persist(new TallyStarted(s))
                .Then(Work.Issue(new IncrementCounter(s.Counter, s.By))),

            ({ Result: { } r }, StartTally s) => ctx.None().Reply(s, new TallyDone(r)), // asker retried
            (_, StartTally) => ctx.Stash(),
            (_, CounterAccepted or CounterCounted) => ctx.Ignore(),
        };

    private static Decision<TallyCommand, TallyEvent> OnOutcome(TallyState state, TallyOutcome outcome, TallyContext ctx) =>
        outcome switch
        {
            CounterIncremented => OnIncremented(state, ctx),
            CounterUnavailable => OnUnavailable(state, ctx),
            CounterRead answer => OnCounted(state, new CountIs(answer.Count), ctx),
        };

    public static WorkItem ReadCount(StartTally request) =>
        Work.Issue(new ReadCounter(request.Counter));

    private static Decision<TallyCommand, TallyEvent> OnIncremented(TallyState state, TallyContext ctx) =>
        state.Pending is { } request ? ctx.None().Then(ReadCount(request)) : ctx.Ignore();

    private static Decision<TallyCommand, TallyEvent> OnUnavailable(TallyState state, TallyContext ctx) =>
        state.Pending is { } request ? ctx.Persist(new TallyFinished(-1)).Reply(request, new TallyDone(-1)) : ctx.Ignore();

    private static Decision<TallyCommand, TallyEvent> OnCounted(TallyState state, CountIs answer, TallyContext ctx) =>
        state.Pending is { } request
            ? ctx.Persist(new TallyFinished(answer.Count)).Reply(request, new TallyDone(answer.Count)).Stop()
            : ctx.Ignore();

    public static TallyState Evolve(TallyState state, TallyEvent @event) =>
        @event switch
        {
            TallyStarted e => state with { Pending = e.Request },
            TallyFinished e => state with { Pending = null, Result = e.Count },
        };
}
