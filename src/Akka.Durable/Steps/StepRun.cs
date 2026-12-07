using System.Collections.Immutable;
using Akka.Serialization.V2;
using Context = Akka.Durable.DecisionContext<Akka.Durable.Steps.StepState, Akka.Durable.Steps.StepCommand, Akka.Durable.Steps.StepEvent>;
using Decision = Akka.Durable.Decision<Akka.Durable.Steps.StepCommand, Akka.Durable.Steps.StepEvent>;
using Handled = Akka.Durable.Handled<Akka.Durable.Steps.StepCommand, Akka.Durable.Steps.StepEvent>;

namespace Akka.Durable.Steps;

internal sealed class StepRun(Func<IStepModel> resolve) : IEntityWorkHooks<StepState, StepCommand, StepEvent>
{
    private IStepModel Model => resolve();

    internal Decision Decide(StepState state, StepCommand command, Context ctx)
    {
        var context = new StepContext(ctx.UtcNow);
        switch (command)
        {
            case StartStepRun start:
                if (state.Started) return Reply(ctx.None(), state.Status);
                var first = Model.Start(WorkValues.Decode(start.Input)!);
                if (first is StepStay)
                    throw new InvalidOperationException("Use Go.To or Go.Finish in start: a new run has no current step.");
                var begin = Change(ctx.Persist(new StepStarted(start.Input)), state, first, context);
                var started = begin.Events.Aggregate(state, Evolve);
                return Reply(begin, started.Status);

            case SignalStepRun signal:
                if (!state.Started)
                    return Reply(ctx.None(), new StepSignalReply((int)StepSignalStatus.NotStarted));
                if (state.Outcome is not null)
                    return Reply(ctx.None(), new StepSignalReply((int)StepSignalStatus.Finished));
                if (state.Signals.Contains(signal.Id))
                    return Reply(ctx.None(), new StepSignalReply((int)StepSignalStatus.Duplicate));
                return Reply(Change(ctx.None(), state,
                    Model.Signal(state.Step!, WorkValues.Decode(state.Data)!, WorkValues.Decode(signal.Signal)!, context), context,
                    signal.Id), new StepSignalReply((int)StepSignalStatus.Accepted));

            case WakeStepRun wake when StepState.IsAtEntry(state, wake.Entry):
                return Change(ctx.None(), state, Model.Wake(state.Step!, WorkValues.Decode(state.Data)!, context), context);

            default:
                return ctx.Ignore();
        }
    }

    internal static StepState Evolve(StepState state, StepEvent change) => change switch
    {
        StepStarted => state with { Started = true },
        StepMoved moved => state with
        {
            Step = moved.Step, Entry = moved.Entry, EnteredAt = moved.At, Data = moved.Data, Answer = null,
            Signals = AddSignal(state, moved.SignalId),
        },
        StepStayed stayed => state with { Data = stayed.Data, Signals = AddSignal(state, stayed.SignalId) },
        StepFinished finished => state with
        {
            Step = null, Entry = null, EnteredAt = null, Data = null, Answer = null, Outcome = finished.Outcome, Signals = [],
        },
        StepAnswered answer => state with { Answer = answer },
        _ => throw new InvalidOperationException($"Unknown step event {change.GetType()}."),
    };

    public void Validate(StepState state) => Model.Validate(state);

    public StepState Settled(StepState state, IStoredWork work) =>
        state.Answer is { } answer && Equals(work.Options.Context, answer.Entry) ? state with { Answer = null } : state;

    public bool TryResume(StepState state, IStoredWork work, out WorkCompletion completion)
    {
        if (state.Answer is { } answer && Equals(work.Options.Context, answer.Entry))
        {
            var value = WorkValues.Decode(answer.Value);
            completion = (WorkStage)answer.Stage == WorkStage.Acknowledged
                ? new(WorkStage.Acknowledged, value)
                : new((WorkStage)answer.Stage, Answer: null, (WorkGiveUpReason)value!);
            return true;
        }
        completion = default;
        return false;
    }

    public Decision Continue(StepState state, IStoredWork work, WorkCompletion completion, Context ctx)
    {
        if (work.Options.Context is not Guid entry || !StepState.IsAtEntry(state, entry))
            return ctx.Ignore();

        var context = new StepContext(ctx.UtcNow);
        var arrival = completion.Stage == WorkStage.Acknowledged ? completion.Answer : completion.GiveUpReason;
        var change = Model.Complete(state.Step!, WorkValues.Decode(state.Data)!, completion.Stage, arrival, context);
        var handled = Change(ctx.None(), state, change, context);
        if (handled.BeforeCommit is { } before && state.Answer is null)
        {
            var checkpoint = new StepAnswered(entry, (int)completion.Stage, WorkValues.Encode(arrival));
            return handled with { BeforeCommit = before with { Checkpoint = checkpoint, Answer = completion.Answer } };
        }
        // A new handler can consume the checkpoint with Stay after a deployment.
        return handled;
    }

    private Handled Change(Handled handled, StepState state, StepChange change, StepContext context, string? signalId = null)
    {
        switch (change)
        {
            case StepMove move:
                var entry = Guid.NewGuid();
                var moved = handled.Persist(new StepMoved(move.Step, entry, context.Now, WorkValues.Encode(move.Data)!, signalId))
                    with { RetireWorkContext = state.Entry };
                if (Model.Due(move.Step, move.Data, context) is { } due)
                    return moved with { BeforeCommit = new($"durable-step-{entry:N}", due, new WakeStepRun(entry)) };
                return Model.Work(move.Step, move.Data, entry) is { } work ? moved.Then(work) : moved;
            case StepStay stay:
                return Model.EqualData(WorkValues.Decode(state.Data)!, stay.Data) ? handled :
                    handled.Persist(new StepStayed(WorkValues.Encode(stay.Data)!, signalId));
            case StepFinish finish:
                return handled.Persist(new StepFinished(WorkValues.Encode(finish.Outcome)!))
                    with { RetireWorkContext = state.Entry };
            default:
                throw new InvalidOperationException($"Unknown step transition {change.GetType()}.");
        }
    }

    private static ImmutableHashSet<string> AddSignal(StepState state, string? id) =>
        id is null ? state.Signals : state.Signals.Add(id);

    private static Handled Reply(Handled handled, object value) => handled.Add(new ReplyEffect(value));
}

internal abstract record StepChange;
internal sealed record StepMove(string Step, object Data) : StepChange;
internal sealed record StepStay(object Data) : StepChange;
internal sealed record StepFinish(object Outcome) : StepChange;

internal abstract record StepCommand : IDurableEntityProtocol;

[AkkaSerializable(Manifest = "durable-step-start-v1")]
internal sealed record StartStepRun([property: AkkaField(0)] object Input) : StepCommand;

[AkkaSerializable(Manifest = "durable-step-signal-v1")]
internal sealed record SignalStepRun(
    [property: AkkaField(0)] string Id,
    [property: AkkaField(1)] object Signal) : StepCommand;

[AkkaSerializable(Manifest = "durable-step-wake-v1")]
internal sealed record WakeStepRun([property: AkkaField(0)] Guid Entry) : StepCommand;

[AkkaSerializable(Manifest = "durable-step-status-v1")]
internal sealed record StepStatusReply(
    [property: AkkaField(0)] bool Started,
    [property: AkkaField(1)] string? Step,
    [property: AkkaField(2)] Guid? Entry,
    [property: AkkaField(3)] DateTimeOffset? EnteredAt,
    [property: AkkaField(4)] object? Outcome) : IDurableEntityProtocol;

[AkkaSerializable(Manifest = "durable-step-signal-reply-v1")]
internal sealed record StepSignalReply([property: AkkaField(0)] int Status) : IDurableEntityProtocol;

internal abstract record StepEvent : IDurableEntityProtocol, IDurableJournalRecord;

[AkkaSerializable(Manifest = "durable-step-started-v1")]
internal sealed record StepStarted([property: AkkaField(0)] object Input) : StepEvent;

[AkkaSerializable(Manifest = "durable-step-moved-v1")]
internal sealed record StepMoved(
    [property: AkkaField(0)] string Step,
    [property: AkkaField(1)] Guid Entry,
    [property: AkkaField(2)] DateTimeOffset At,
    [property: AkkaField(3)] object Data,
    [property: AkkaField(4)] string? SignalId) : StepEvent;

[AkkaSerializable(Manifest = "durable-step-stayed-v1")]
internal sealed record StepStayed(
    [property: AkkaField(0)] object Data,
    [property: AkkaField(1)] string? SignalId) : StepEvent;

[AkkaSerializable(Manifest = "durable-step-finished-v1")]
internal sealed record StepFinished([property: AkkaField(0)] object Outcome) : StepEvent;

[AkkaSerializable(Manifest = "durable-step-answered-v1")]
internal sealed record StepAnswered(
    [property: AkkaField(0)] Guid Entry,
    [property: AkkaField(1)] int Stage,
    [property: AkkaField(2)] object? Value) : StepEvent;

[AkkaSerializable(Manifest = "durable-step-state-v1")]
internal sealed record StepState(
    [property: AkkaField(0)] bool Started,
    [property: AkkaField(1)] string? Step,
    [property: AkkaField(2)] Guid? Entry,
    [property: AkkaField(3)] DateTimeOffset? EnteredAt,
    [property: AkkaField(4)] object? Data,
    [property: AkkaField(5)] object? Outcome,
    [property: AkkaField(6)] ImmutableHashSet<string> Signals,
    [property: AkkaField(7)] StepAnswered? Answer) : IDurableEntityProtocol
{
    internal static readonly StepState Empty = new(false, null, null, null, null, null, [], null);
    internal StepStatusReply Status => new(Started, Step, Entry, EnteredAt, Outcome);

    internal static bool IsAtEntry(StepState state, Guid entry) => state.Entry == entry;
}
