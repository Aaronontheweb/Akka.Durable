using Akka.Actor;
using Akka.Cluster.Sharding;

namespace Akka.Durable;

/// <summary>The current step and outcome of a run, if it has started.</summary>
public sealed record StepWorkflowStatus<TStep, TOutcome>(WorkflowRunState State, TStep? Step, TOutcome? Outcome);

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

    public WorkflowId Id { get; }

    public async Task<StartResult<TOutcome>> Start(TStep input, CancellationToken cancellationToken = default)
    {
        var reply = (RunStartReply)await Ask(new RunStart(WorkValues.Encode(_stepCase(input))!), cancellationToken).ConfigureAwait(false);
        if (reply.Started) return new Started();
        if (reply.Finished is { } finished) return new AlreadyFinished<TOutcome>(_outcome(finished.Outcome));
        return new AlreadyRunning();
    }

    public async Task<WorkflowSignalStatus> Signal(TSignal signal, string? signalId = null,
        CancellationToken cancellationToken = default)
    {
        var reply = (RunSignalReply)await Ask(new RunSignal(signalId ?? Guid.NewGuid().ToString("N"),
            WorkValues.Encode(_signalCase(signal))!), cancellationToken).ConfigureAwait(false);
        return reply.Status;
    }

    public async Task<StepWorkflowStatus<TStep, TOutcome>> GetStatus(CancellationToken cancellationToken = default)
    {
        var reply = (EntityStateReply)await Ask(GetEntityState.Instance, cancellationToken).ConfigureAwait(false);
        return Read(reply).State;
    }

    public Task<StepWorkflowStatus<TStep, TOutcome>> GetStatusAsync(CancellationToken cancellationToken = default) =>
        GetStatus(cancellationToken);

    public async Task<TOutcome> WaitForOutcome(CancellationToken cancellationToken = default)
    {
        var snapshot = await StateSubscription.WaitAsync(_system, _route.Actor, new EntityId(Id.Value), Read,
            status => status.State == WorkflowRunState.Finished, cancellationToken).ConfigureAwait(false);
        return snapshot.State.Outcome!;
    }

    private StateSnapshot<StepWorkflowStatus<TStep, TOutcome>> Read(EntityStateReply reply)
    {
        var view = (StepRunView)reply.State;
        var state = view.Finished is not null ? WorkflowRunState.Finished :
            view.Step is not null ? WorkflowRunState.Running : WorkflowRunState.NotStarted;
        return new(new(state, view.Step is { } step ? _step(step) : default,
            view.Finished is { } finish ? _outcome(finish.Outcome) : default), reply.SequenceNr);
    }

    private Task<object> Ask(object message, CancellationToken cancellationToken) =>
        _route.Actor.Ask<object>(new ShardingEnvelope(Id.Value, _route.Headers?.Wrap(message) ?? message), cancellationToken);
}
