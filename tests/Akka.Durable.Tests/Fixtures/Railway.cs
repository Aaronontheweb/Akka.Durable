using Akka.Actor;
using Akka.Serialization;
using Akka.Serialization.V2;

namespace Akka.Durable.Tests.Fixtures;

using RailwayContext = DecisionContext<RailwayState, RailwayCommand, RailwayEvent>;
using RailwayDecision = Decision<RailwayCommand, RailwayEvent>;

// Two-track entity: a request becomes an effect, the effect's handler answers with one of two outcome
// outcomes, and OnOutcome handles success or rejection.

public interface IRailwayProtocol;

[AkkaSerializable(Manifest = "railway-state-v1")]
public sealed record RailwayState([property: AkkaField(0)] int Count) : IRailwayProtocol;

[AkkaSerializable(Manifest = "railway-adjust-v1")]
public sealed record Adjust([property: AkkaField(0)] int By) : IRailwayProtocol, IReplies<RailwayCommand, AdjustmentReply>
{
    public RailwayCommand ToCommand() => new(this);
}

/// <summary>Persists <see cref="Before"/> first, then continues as an <see cref="Adjust"/> of <see cref="By"/>.</summary>
[AkkaSerializable(Manifest = "railway-begin-adjust-v1")]
public sealed record BeginAdjust([property: AkkaField(0)] int Before, [property: AkkaField(1)] int By)
    : IRailwayProtocol, IReplies<RailwayCommand, AdjustmentReply>
{
    public RailwayCommand ToCommand() => new(this);
}

[AkkaSerializable(Manifest = "railway-calculated-v1")]
public sealed record Calculated([property: AkkaField(0)] int Result) : IRailwayProtocol;

[AkkaSerializable(Manifest = "railway-calculation-failed-v1")]
public sealed record CalculationFailed([property: AkkaField(0)] string Reason) : IRailwayProtocol;

[AkkaSerializable(Manifest = "railway-calculation-answered-v1")]
public sealed record CalculationAnswered([property: AkkaField(0)] Adjust Request, [property: AkkaField(1)] int? Result, [property: AkkaField(2)] string? Failure) : IRailwayProtocol;

[AkkaSerializable(Manifest = "railway-calculation-gave-up-v1")]
public sealed record CalculationGaveUp([property: AkkaField(0)] Adjust Request) : IRailwayProtocol;
[AkkaSerializable(Manifest = "railway-command-v1")]
public readonly union RailwayCommand(Adjust, BeginAdjust) : IRailwayProtocol;
public readonly union RailwayOutcome(CalculationAnswered, CalculationGaveUp);

[AkkaSerializable(Manifest = "railway-added-v1")]
public sealed record Added([property: AkkaField(0)] int Value) : IRailwayProtocol;

[AkkaSerializable(Manifest = "railway-event-v1")]
public readonly union RailwayEvent(Added) : IRailwayProtocol;

[AkkaSerializable(Manifest = "railway-adjusted-v1")]
public sealed record Adjusted([property: AkkaField(0)] int Count) : IRailwayProtocol;

[AkkaSerializable(Manifest = "railway-rejected-v1")]
public sealed record AdjustmentRejected([property: AkkaField(0)] string Reason) : IRailwayProtocol;

[AkkaSerializable(Manifest = "railway-reply-v1")]
public readonly union AdjustmentReply(Adjusted, AdjustmentRejected) : IRailwayProtocol;

/// <summary>The effect: what to calculate, and for which request.</summary>
[AkkaSerializable(Manifest = "railway-calculate-v1")]
public sealed record Calculate([property: AkkaField(0)] Adjust Request, [property: AkkaField(1)] int By)
    : IRailwayProtocol;

[AkkaSerializer<IRailwayProtocol>("railway-test", 22600)]
public sealed partial class RailwaySerializer : AkkaSerializer
{
    public static partial SerializerDetails CreateSerializerDetails(ExtendedActorSystem system);
}

public static class Railway
{
    public static readonly EntityDefinition<RailwayState, RailwayCommand, RailwayEvent, RailwayOutcome> Definition = new EntityDefinition<RailwayState, RailwayCommand, RailwayEvent, RailwayOutcome>(
        new EntityTypeName("railway"), _ => new RailwayState(0), Decide, OnOutcome,
        (state, e) => e switch { Added added => state with { Count = state.Count + added.Value } })
        .Effect((ScopedCalculator service, Calculate e) => service.TryCalculateAsync(e.By, Durable.Token),
            answer: (e, result) => result switch
            {
                Calculated value => new CalculationAnswered(e.Request, value.Result, null),
                CalculationFailed failed => new CalculationAnswered(e.Request, null, failed.Reason),
            },
            gaveUp: (e, _) => new CalculationGaveUp(e.Request), retry: Retry.Once);

    public static RailwayDecision Decide(RailwayState state, RailwayCommand command, RailwayContext ctx) =>
        command switch
        {
            Adjust request => ctx.None().Then(Calculate(request)),
            BeginAdjust request => ctx.Persist(new Added(request.Before)).Then(Calculate(new Adjust(request.By))),
        };

    public static RailwayDecision OnOutcome(RailwayState state, RailwayOutcome outcome, RailwayContext ctx) =>
        outcome switch
        {
            CalculationAnswered answer => OnCalculated(state, ToCalculation(answer), answer.Request, ctx),
            CalculationGaveUp failed => OnGiveUp(state, failed.Request, ctx),
        };

    public static WorkItem Calculate(Adjust request) => Work.Issue(new Calculate(request, request.By));

    public static Calculation ToCalculation(CalculationAnswered answer) => answer.Result is { } value
        ? new Calculated(value) : new CalculationFailed(answer.Failure!);

    private static RailwayDecision OnCalculated(RailwayState state, Calculation result, Adjust request, RailwayContext ctx) =>
        result switch
        {
            Calculated { Result: < 0 } => ctx.None().Reply(request, new AdjustmentRejected("negative result")),
            Calculated value => ctx.Persist(new Added(value.Result)).Reply(request, new Adjusted(state.Count + value.Result)),
            CalculationFailed failed => ctx.None().Reply(request, new AdjustmentRejected(failed.Reason)),
        };

    private static RailwayDecision OnGiveUp(RailwayState state, Adjust request, RailwayContext ctx) =>
        ctx.None().Reply(request, new AdjustmentRejected("calculation unavailable"));
}

public readonly union Calculation(Calculated, CalculationFailed);

public sealed class Calculator
{
    public Func<int, CancellationToken, Task<int>> Calculate { get; set; } = (value, _) => Task.FromResult(value);
}

public sealed class ScopedCalculator(Calculator calculator, EffectRecorder recorder) : IAsyncDisposable
{
    public Task<int> CalculateAsync(int value, CancellationToken ct)
    {
        recorder.Add($"calculate:{value}");
        return calculator.Calculate(value, ct);
    }

    public async Task<Calculation> TryCalculateAsync(int value, CancellationToken ct)
    {
        try
        {
            return new Calculated(await CalculateAsync(value, ct));
        }
        catch (Exception error) when (!ct.IsCancellationRequested)
        {
            return new CalculationFailed(error.Message);
        }
    }

    public ValueTask DisposeAsync()
    {
        recorder.Add("disposed");
        return ValueTask.CompletedTask;
    }
}
