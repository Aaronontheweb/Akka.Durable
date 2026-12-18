using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using Akka.Serialization.V2;
using Akka.Actor;
using Akka.Cluster.Sharding;

namespace Akka.Durable;

public sealed record Started;
public sealed record AlreadyRunning;
public sealed record AlreadyFinished<TOutcome>(TOutcome Outcome);

/// <summary>The result of starting a run by ID.</summary>
public readonly union StartResult<TOutcome>(Started, AlreadyRunning, AlreadyFinished<TOutcome>);

/// <summary>The current state of one pending effect or workflow signal.</summary>
[AkkaSerializable(Manifest = "durable-step-pending-work-v1")]
public sealed record StepPendingWork(
    [property: AkkaField(0)] object Effect,
    [property: AkkaField(1)] int Attempt,
    [property: AkkaField(2)] DateTimeOffset? NextTry,
    [property: AkkaField(3)] string? LastError) : IDurableEntityProtocol;

/// <summary>The current step and outcome of a run, if it has started.</summary>
public sealed record StepWorkflowStatus<TStep, TOutcome>(WorkflowRunState State, TStep? Step, TOutcome? Outcome)
{
    /// <summary>The due time of the current step's stored wake, if it is waiting for one.</summary>
    public DateTimeOffset? NextWake { get; init; }

    /// <summary>The time the run finished, if it has finished.</summary>
    public DateTimeOffset? FinishedAt { get; init; }

    /// <summary>The work that has yet to settle, in issue order.</summary>
    public ImmutableArray<StepPendingWork> PendingWork { get; init; } = [];
}

/// <summary>A reference to one step workflow run.</summary>
public sealed class StepWorkflowRunRef<TStep, TSignal, TOutcome>
    where TStep : notnull where TSignal : notnull where TOutcome : notnull
{
    private readonly ActorSystem _system;
    private readonly WorkTargetRoute _route;
    private readonly Func<TStep, object> _stepCase;
    private readonly Func<TSignal, object> _signalCase;
    private readonly Func<object, TStep> _step;
    private readonly Func<object, TOutcome> _outcome;

    internal StepWorkflowRunRef(WorkflowId id, ActorSystem system, WorkTargetRoute route,
        Func<TStep, object> stepCase, Func<TSignal, object> signalCase, Func<object, TStep> step, Func<object, TOutcome> outcome)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(id.Value);
        (Id, _system, _route, _stepCase, _signalCase, _step, _outcome) =
            (id, system, route, stepCase, signalCase, step, outcome);
    }

    /// <summary>The ID of this run.</summary>
    public WorkflowId Id { get; }

    /// <summary>Starts the run at its initial step if the run does not exist yet.</summary>
    public async Task<StartResult<TOutcome>> Start(TStep input, CancellationToken cancellationToken = default)
    {
        var reply = (RunStartReply)await Ask(new RunStart(_stepCase(input)), cancellationToken).ConfigureAwait(false);
        if (reply.Started) return new Started();
        if (reply.Finished is { } finished) return new AlreadyFinished<TOutcome>(_outcome(finished.Outcome));
        return new AlreadyRunning();
    }

    /// <summary>Offers a signal. Pass the same ID when delivering the same signal again.</summary>
    public async Task<WorkflowSignalStatus> Signal(TSignal signal, string? signalId = null,
        CancellationToken cancellationToken = default)
    {
        var reply = (RunSignalReply)await Ask(new RunSignal(signalId,
            _signalCase(signal)), cancellationToken).ConfigureAwait(false);
        return reply.Status;
    }

    /// <summary>Reads the current status, including before the run starts.</summary>
    public async Task<StepWorkflowStatus<TStep, TOutcome>> GetStatusAsync(CancellationToken cancellationToken = default)
    {
        // A read carries no headers, as on an entity ref: the run accepts only starts and signals with headers.
        var reply = (EntityStateReply)await _route.Actor.Ask<object>(
            new ShardingEnvelope(Id.Value, GetEntityState.Instance), AskWait.For(cancellationToken), cancellationToken)
            .ConfigureAwait(false);
        return Read(reply).State;
    }

    /// <summary>Waits for the first matching snapshot, including the current one.</summary>
    /// <remarks>The predicate runs locally on each snapshot. Keep it short and do not block.</remarks>
    public Task<StateSnapshot<StepWorkflowStatus<TStep, TOutcome>>> WaitForStatusAsync(
        Func<StepWorkflowStatus<TStep, TOutcome>, bool> until, CancellationToken cancellationToken) =>
        StateSubscription.WaitAsync(_system, _route.Actor, new EntityId(Id.Value), Read, until, cancellationToken,
            observeSameSequence: true);

    /// <summary>Watches the current status, then each live change, through the finished snapshot.</summary>
    /// <remarks>
    /// Enumeration starts the subscription. It ends on cancellation, disposal, or after it yields the finished snapshot.
    /// If the run actor stops, the subscription resumes from the current status of the next incarnation.
    /// </remarks>
    public IAsyncEnumerable<StateSnapshot<StepWorkflowStatus<TStep, TOutcome>>> WatchStatusAsync(
        CancellationToken cancellationToken = default) =>
        WatchSnapshots(Id,
            sink => StateSubscription.Subscribe(_system, _route.Actor, new EntityId(Id.Value), sink, observeSameSequence: true),
            Read, cancellationToken);

    internal static IAsyncEnumerable<StateSnapshot<StepWorkflowStatus<TStep, TOutcome>>> WatchSnapshots(
        WorkflowId id, Func<IStateSink, Action> subscribe,
        Func<EntityStateReply, StateSnapshot<StepWorkflowStatus<TStep, TOutcome>>> read, CancellationToken cancellationToken) =>
        StateSubscription.WatchAsync(new EntityId(id.Value), subscribe, read,
            status => status.State == WorkflowRunState.Finished, cancellationToken, bufferAll: true);

    /// <summary>Waits for the outcome, including before the run starts.</summary>
    public async Task<TOutcome> WaitForOutcome(CancellationToken cancellationToken = default)
    {
        var snapshot = await WaitForStatusAsync(status => status.State == WorkflowRunState.Finished, cancellationToken)
            .ConfigureAwait(false);
        return snapshot.State.Outcome!;
    }

    private StateSnapshot<StepWorkflowStatus<TStep, TOutcome>> Read(EntityStateReply reply) => Read(reply, _step, _outcome);

    internal static StateSnapshot<StepWorkflowStatus<TStep, TOutcome>> Read(
        EntityStateReply reply, Func<object, TStep> packStep, Func<object, TOutcome> packOutcome)
    {
        var view = (StepRunView)reply.State!;
        var state = view.Finished is not null ? WorkflowRunState.Finished :
            view.Step is not null ? WorkflowRunState.Running : WorkflowRunState.NotStarted;
        return new(new(state, view.Step is { } step ? packStep(step) : default,
            view.Finished is { } finish ? packOutcome(finish.Outcome) : default)
        {
            NextWake = view.NextWake,
            FinishedAt = view.Finished?.At,
            PendingWork = view.PendingWork.IsDefaultOrEmpty ? [] : view.PendingWork,
        }, reply.SequenceNr);
    }

    private Task<object> Ask(object message, CancellationToken cancellationToken) =>
        _route.Actor.Ask<object>(new ShardingEnvelope(Id.Value, _route.Headers?.Wrap(message) ?? message),
            AskWait.For(cancellationToken), cancellationToken);
}
