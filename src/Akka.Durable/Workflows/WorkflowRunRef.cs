using System.Runtime.CompilerServices;
using Akka.Actor;
using Akka.Cluster.Sharding;

namespace Akka.Durable;

/// <summary>A typed reference to one durable run.</summary>
public sealed class WorkflowRunRef<TInput, TSignal, TOutcome>
    where TInput : notnull where TSignal : IUnion where TOutcome : notnull
{
    private readonly WorkTargetRoute _route;
    private readonly HeaderPropagation _headers;

    internal WorkflowRunRef(WorkflowId id, WorkTargetRoute route, HeaderPropagation headers)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(id.Value);
        (Id, _route, _headers) = (id, route, headers);
    }

    public WorkflowId Id { get; }

    public async Task<StartResult<TOutcome>> Start(TInput input, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(input);
        var reply = await Ask<RunStartReply>(new RunStart(WorkValues.Encode(input)!), cancellationToken).ConfigureAwait(false);
        if (reply.Started) return new Started();
        if (reply.Finished is { } finished)
            return new AlreadyFinished<TOutcome>((TOutcome)WorkValues.Decode(finished.Outcome)!);
        return new AlreadyRunning();
    }

    /// <summary>Offers a signal. Pass the same signal ID on each delivery of the same signal.</summary>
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
        return new(reply.State, reply.Finished is { } finished ? (TOutcome)WorkValues.Decode(finished.Outcome)! : default,
            reply.Step, reply.Operation, reply.NextWake, reply.Description, reply.Error, reply.History);
    }

    private Task<TReply> Ask<TReply>(object message, CancellationToken cancellationToken) =>
        _route.Actor.Ask<TReply>(new ShardingEnvelope(Id.Value, _headers.Wrap(message)), cancellationToken);
}
