namespace Akka.Durable;

/// <summary>The work of starting one child workflow, as exposed in <see cref="WorkGaveUp.Work"/>.</summary>
public sealed record StartChildWorkflow(WorkflowTypeName Workflow, WorkflowId Id, object Input);

/// <summary>The work of reading one child workflow, as exposed in <see cref="WorkGaveUp.Work"/>.</summary>
public sealed record ObserveChildWorkflow(WorkflowTypeName Workflow, WorkflowId Id);

public readonly partial record struct WorkContext<TInput, TFact>
{
    /// <summary>
    /// Starts a child workflow at <paramref name="id"/>. Its typed start reply becomes a fact through
    /// <paramref name="then"/>. Host the child with <c>WithDurableWorkflow</c> in the same actor system.
    /// </summary>
    /// <remarks>
    /// Build the id and input from durable data. Repeat an unacknowledged start with the same id. If the child
    /// has already started, it keeps its original input and replies with its running or finished condition.
    /// This is bounded work. A failed, timed-out or interrupted attempt goes through the parent's <c>GaveUp</c>.
    /// </remarks>
    public ExecuteWork<TFact> StartChild<TChildInput, TChildState, TChildFact, TChildOutcome>(
        WorkflowDefinition<TChildInput, TChildState, TChildFact, TChildOutcome> definition,
        WorkflowId id, TChildInput input, Func<StartResult<TChildOutcome>, TFact> then)
        where TChildInput : notnull
        where TChildState : notnull
        where TChildFact : notnull
        where TChildOutcome : notnull
    {
        ArgumentNullException.ThrowIfNull(definition);
        ArgumentException.ThrowIfNullOrEmpty(id.Value, nameof(id));
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(then);
        var workflow = definition.TypeName;
        return new ExecuteWork<TFact>(new StartChildWorkflow(workflow, id, input))
        {
            Resolve = (services, _) => async ct => then(
                await HostedWorkflowTargets.Get<TChildInput, TChildState, TChildFact, TChildOutcome>(services, workflow, id)
                    .Start(input, ct)),
        };
    }

    /// <summary>
    /// Reads a child workflow once and maps its typed status to a fact. A finished child returns its journaled
    /// outcome, even if it finished while the parent was stopped.
    /// </summary>
    /// <remarks>
    /// This is bounded work, including when the child is still running. Use <c>Again(delay)</c> in the parent
    /// to read the same child again later, or react immediately to the result. An unsuccessful read goes through
    /// the parent's <c>GaveUp</c>. Moving or finishing the parent does not affect the child.
    /// </remarks>
    public ExecuteWork<TFact> ObserveChild<TChildInput, TChildState, TChildFact, TChildOutcome>(
        WorkflowDefinition<TChildInput, TChildState, TChildFact, TChildOutcome> definition,
        WorkflowId id, Func<WorkflowStatus<TChildState, TChildOutcome>, TFact> then)
        where TChildInput : notnull
        where TChildState : notnull
        where TChildFact : notnull
        where TChildOutcome : notnull
    {
        ArgumentNullException.ThrowIfNull(definition);
        ArgumentException.ThrowIfNullOrEmpty(id.Value, nameof(id));
        ArgumentNullException.ThrowIfNull(then);
        var workflow = definition.TypeName;
        return new ExecuteWork<TFact>(new ObserveChildWorkflow(workflow, id))
        {
            Resolve = (services, _) => async ct =>
            {
                var child = HostedWorkflowTargets.Get<TChildInput, TChildState, TChildFact, TChildOutcome>(services, workflow, id);
                return then((await child.GetStateAsync(ct)).State);
            },
        };
    }
}
