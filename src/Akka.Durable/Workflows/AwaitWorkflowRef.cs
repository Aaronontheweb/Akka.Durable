using System.Runtime.CompilerServices;

namespace Akka.Durable;

public static class AwaitWorkflowRefExtensions
{
    /// <summary>
    /// Gets a reference to an await workflow. <c>Notify</c> accepts the workflow's signal, and state reads
    /// expose its domain checkpoint. Use the name, input, checkpoint, signal and outcome types of the hosted workflow.
    /// </summary>
    /// <remarks>
    /// An actor system can host one await workflow for each pair of input and outcome types. Await workflows
    /// share the transport types that carry checkpoints and signals. Use distinct input or outcome types to
    /// host more than one workflow for the same operation.
    /// </remarks>
    /// <exception cref="InvalidOperationException">
    /// The actor system has no compatible hosted await workflow.
    /// </exception>
    public static IWorkflowRef<TInput, TState, TSignal, TOutcome> Get<TInput, TState, TSignal, TOutcome>(
        this AwaitWorkflow<TInput, TState, TSignal, TOutcome> workflow, IServiceProvider services, WorkflowId id)
        where TInput : notnull
        where TState : notnull
        where TSignal : notnull
        where TOutcome : notnull
    {
        ArgumentNullException.ThrowIfNull(workflow);
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrEmpty(id.Value, nameof(id));
        var reference = HostedWorkflowTargets.Get<TInput, AwaitWorkflowState, AwaitWorkflowFact, TOutcome>(
            services, workflow.Definition.TypeName, id, (typeof(TState), typeof(TSignal)));
        return new AwaitWorkflowRef<TInput, TState, TSignal, TOutcome>(workflow, reference);
    }
}

internal sealed class AwaitWorkflowRef<TInput, TState, TSignal, TOutcome>(
    AwaitWorkflow<TInput, TState, TSignal, TOutcome> workflow,
    IWorkflowRef<TInput, AwaitWorkflowState, AwaitWorkflowFact, TOutcome> reference)
    : IWorkflowRef<TInput, TState, TSignal, TOutcome>
    where TInput : notnull
    where TState : notnull
    where TSignal : notnull
    where TOutcome : notnull
{
    public WorkflowId Id => reference.Id;

    public Task<StartResult<TOutcome>> Start(TInput input, CancellationToken cancellationToken = default) =>
        reference.Start(input, cancellationToken);

    public Task<DeliveryResult<TOutcome>> Notify(TSignal fact, CancellationToken cancellationToken = default) =>
        reference.Notify(workflow.Signal(fact), cancellationToken);

    public Task<DeliveryResult<TOutcome>> Cancel(string reason, string by, CancellationToken cancellationToken = default) =>
        reference.Cancel(reason, by, cancellationToken);

    public Task<TOutcome> WaitForOutcome(CancellationToken cancellationToken) =>
        reference.WaitForOutcome(cancellationToken);

    public async Task<StateSnapshot<WorkflowStatus<TState, TOutcome>>> GetStateAsync(
        CancellationToken cancellationToken = default) =>
        ToCheckpoint(await reference.GetStateAsync(cancellationToken));

    public async Task<StateSnapshot<WorkflowStatus<TState, TOutcome>>> WaitForStateAsync(
        Func<WorkflowStatus<TState, TOutcome>, bool> until, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(until);
        return ToCheckpoint(await reference.WaitForStateAsync(status => until(ToCheckpoint(status)), cancellationToken));
    }

    public async IAsyncEnumerable<StateSnapshot<WorkflowStatus<TState, TOutcome>>> WatchStateAsync(
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        await foreach (var snapshot in reference.WatchStateAsync(cancellationToken))
            yield return ToCheckpoint(snapshot);
    }

    private StateSnapshot<WorkflowStatus<TState, TOutcome>> ToCheckpoint(
        StateSnapshot<WorkflowStatus<AwaitWorkflowState, TOutcome>> snapshot) =>
        new(ToCheckpoint(snapshot.State), snapshot.SequenceNr);

    private WorkflowStatus<TState, TOutcome> ToCheckpoint(WorkflowStatus<AwaitWorkflowState, TOutcome> status) =>
        status switch
        {
            WorkflowNotStarted waiting => waiting,
            WorkflowRunning<AwaitWorkflowState> running => new WorkflowRunning<TState>(workflow.Checkpoint(running.State), running.Since),
            WorkflowFinished<TOutcome> finished => finished,
        };
}
