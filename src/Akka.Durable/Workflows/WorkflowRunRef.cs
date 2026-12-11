using System.Runtime.CompilerServices;
using Akka.Actor;
using Akka.Cluster.Sharding;

namespace Akka.Durable;

public sealed record Started;
public sealed record AlreadyRunning;
public sealed record AlreadyFinished<TOutcome>(TOutcome Outcome);
/// <summary>The run is already stored and needs to be released before it can continue.</summary>
public sealed record AlreadyParked;

/// <summary>The result of starting a run by ID.</summary>
public readonly union StartResult<TOutcome>(Started, AlreadyRunning, AlreadyFinished<TOutcome>, AlreadyParked);

/// <summary>A typed reference to one durable run.</summary>
public sealed class WorkflowRunRef<TInput, TSignal, TOutcome>
    where TInput : notnull where TSignal : notnull where TOutcome : notnull
{
    private readonly WorkTargetRoute _route;
    private readonly HeaderPropagation _headers;
    private readonly ActorSystem _system;

    internal WorkflowRunRef(WorkflowId id, WorkTargetRoute route, HeaderPropagation headers, ActorSystem system)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(id.Value);
        (Id, _route, _headers, _system) = (id, route, headers, system);
    }

    public WorkflowId Id { get; }

    public async Task<StartResult<TOutcome>> Start(TInput input, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(input);
        var reply = await Ask<RunStartReply>(new RunStart(WorkValues.Encode(input)!), cancellationToken).ConfigureAwait(false);
        if (reply.Parked) return new AlreadyParked();
        if (reply.Started) return new Started();
        if (reply.Finished is { } finished)
            return new AlreadyFinished<TOutcome>(ReadOutcome(finished));
        return new AlreadyRunning();
    }

    /// <summary>Offers a signal, including to a parked run. Pass the same ID on each delivery of the same signal.</summary>
    public async Task<WorkflowSignalStatus> Signal(TSignal signal, string? signalId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(signal);
        var reply = await Ask<RunSignalReply>(new RunSignal(signalId ?? Guid.NewGuid().ToString("N"),
            WorkValues.Encode(signal)!), cancellationToken).ConfigureAwait(false);
        return reply.Status;
    }

    public async Task<WorkflowRunStatus<TOutcome>> GetStatusAsync(CancellationToken cancellationToken = default)
    {
        var reply = await Ask<RunInspection>(InspectRun.Instance, cancellationToken).ConfigureAwait(false);
        return Read(reply);
    }

    internal Task<RunHistoryReply> CaptureHistoryAsync(CancellationToken cancellationToken) =>
        Ask<RunHistoryReply>(CaptureRunHistory.Instance, cancellationToken);

    /// <summary>Accepts the current key at the named mismatch and resumes this run. The recorded answer still has to match.</summary>
    public Task AcceptStepKeyAsync(int step, WorkflowStepKey key, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(step);
        ArgumentNullException.ThrowIfNull(key);
        return Ask<RunStepChange>(new AcceptRunStepKey(step, key), cancellationToken);
    }

    /// <summary>Waits for a matching run status. The predicate runs locally on each live snapshot.</summary>
    public Task<StateSnapshot<WorkflowRunStatus<TOutcome>>> WaitForStatusAsync(
        Func<WorkflowRunStatus<TOutcome>, bool> until, CancellationToken cancellationToken) =>
        StateSubscription.WaitAsync(_system, _route.Actor, new EntityId(Id.Value), ReadSnapshot, until, cancellationToken,
            observeSameSequence: true);

    /// <summary>Waits for the outcome, including before the run starts. Fails if the run parks.</summary>
    public async Task<TOutcome> WaitForOutcome(CancellationToken cancellationToken)
    {
        var snapshot = await WaitForStatusAsync(status => status.State is WorkflowRunState.Finished or WorkflowRunState.Parked,
                cancellationToken)
            .ConfigureAwait(false);
        if (snapshot.State.State == WorkflowRunState.Finished) return snapshot.State.Outcome!;
        throw new InvalidOperationException(snapshot.State.Error ?? $"Workflow run '{Id.Value}' is parked.");
    }

    /// <summary>Watches the run's live status, including the terminal snapshot when the run finishes.</summary>
    public IAsyncEnumerable<StateSnapshot<WorkflowRunStatus<TOutcome>>> WatchStatusAsync(CancellationToken cancellationToken = default) =>
        StateSubscription.WatchAsync(_system, _route.Actor, new EntityId(Id.Value), ReadSnapshot,
            status => status.State == WorkflowRunState.Finished, cancellationToken, observeSameSequence: true);

    private static StateSnapshot<WorkflowRunStatus<TOutcome>> ReadSnapshot(EntityStateReply snapshot) =>
        new(Read((RunInspection)snapshot.State!), snapshot.SequenceNr);

    private static WorkflowRunStatus<TOutcome> Read(RunInspection reply) =>
        new(reply.State, reply.Finished is { } finished ? ReadOutcome(finished) : default,
            reply.Step, reply.Operation, reply.NextWake, reply.Description, reply.Error, reply.History);

    private static TOutcome ReadOutcome(RunFinished finished)
    {
        var outcome = WorkValues.Decode(finished.Outcome);
        return outcome is TOutcome typed && typed is not IUnion { Value: null }
            ? typed
            : throw new InvalidCastException($"Stored workflow outcome has type {outcome?.GetType().FullName ?? "(null)"}, expected {typeof(TOutcome).FullName}.");
    }

    private Task<TReply> Ask<TReply>(object message, CancellationToken cancellationToken) =>
        _route.Actor.Ask<TReply>(new ShardingEnvelope(Id.Value, _headers.Wrap(message)), cancellationToken);
}
