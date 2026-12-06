using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using Xunit;

namespace Akka.Durable.TestKit;

public sealed partial class DeciderScenario<TState, TCommand, TEvent>
{
    /// <summary>Decides a work answer against the state recovered from the scenario's events.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> WhenAnswered(WorkItem work, object? answer = null) =>
        WhenContinued(work, isAnswer: true, answer, default);

    /// <summary>Decides a work give-up against the state recovered from the scenario's events.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> WhenWorkGaveUp(WorkItem work) =>
        WhenWorkGaveUp(work, WorkGiveUpReason.RetriesExhausted);

    /// <summary>Decides a work give-up with the given reason.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> WhenWorkGaveUp(WorkItem work, WorkGiveUpReason reason) =>
        WhenContinued(work, isAnswer: false, answer: null, reason);

    private DeciderOutcome<TState, TCommand, TEvent> WhenContinued(
        WorkItem work, bool isAnswer, object? answer, WorkGiveUpReason reason)
    {
        ArgumentNullException.ThrowIfNull(work);
        var options = work.Inspect().Options;
        if ((isAnswer ? options.Then : options.GaveUp) is null)
            throw new Xunit.Sdk.XunitException($"The work has no {(isAnswer ? "answer" : "give-up")} continuation.");
        var (state, context) = Recover();
        var decision = isAnswer ? work.Answer(state, context, answer) : work.GiveUp(state, context, reason);
        return new DeciderOutcome<TState, TCommand, TEvent>(definition, state, decision);
    }
}

public sealed partial class DeciderOutcome<TState, TCommand, TEvent>
{
    /// <summary>The work issued by the decision.</summary>
    public ImmutableArray<WorkItem> Work => Handled.ToDecision().WorkItems();

    public bool RetryRequested => Handled.RetryRequested;

    /// <summary>Asserts that the decision calls the service with these arguments.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> Call<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService>(
        Expression<Func<TService, Task>> call)
    {
        var expected = (StoredCall)Work<TState, TCommand, TEvent>.Call(call).Inspect();
        Assert.Contains(Work, item => item.Inspect() is StoredCall actual &&
            actual.Method == expected.Method && actual.Arguments.SequenceEqual(expected.Arguments));
        return this;
    }

    /// <summary>Asserts that the decision asks the target this command.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> Ask<TTarget, TReply>(
        EntityTarget<TTarget> target, IReplies<TTarget, TReply> command) where TReply : notnull
    {
        var expected = (StoredAsk)target.Ask(command).Inspect();
        Assert.Contains(Work, item => item.Inspect() is StoredAsk actual &&
            actual.EntityType == expected.EntityType && actual.EntityId == expected.EntityId &&
            actual.ReplyType == expected.ReplyType && Equals(actual.Command, expected.Command));
        return this;
    }

    /// <summary>Asserts that the decision signals the target with this value.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> Signal<TSignal>(WorkflowTarget<TSignal> target, TSignal signal)
    {
        var expected = (StoredSignal)target.Signal(signal).Inspect();
        Assert.Contains(Work, item => item.Inspect() is StoredSignal actual &&
            actual.WorkflowType == expected.WorkflowType && actual.WorkflowId == expected.WorkflowId &&
            Equals(actual.Signal, expected.Signal));
        return this;
    }

    /// <summary>Asserts that the decision starts the workflow at this id and with this input.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> Start<TInput, TSignal, TOutcome>(
        WorkflowType<TInput, TSignal, TOutcome> workflow, WorkflowId id, TInput input)
        where TInput : notnull where TSignal : System.Runtime.CompilerServices.IUnion where TOutcome : notnull =>
        AssertStart((StoredStart)workflow.Start(id, input).Inspect());

    /// <summary>Asserts that the decision starts the workflow at this id and with this input.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> Start<TInput, TWorkflowState, TSignal, TOutcome>(
        WorkflowDefinition<TInput, TWorkflowState, TSignal, TOutcome> definition, WorkflowId id, TInput input)
        where TInput : notnull where TWorkflowState : notnull where TSignal : notnull where TOutcome : notnull =>
        AssertStart((StoredStart)definition.Start(id, input).Inspect());

    private DeciderOutcome<TState, TCommand, TEvent> AssertStart(StoredStart expected)
    {
        Assert.Contains(Work, item => item.Inspect() is StoredStart actual &&
            actual.WorkflowType == expected.WorkflowType && actual.WorkflowId == expected.WorkflowId &&
            Equals(actual.Input, expected.Input));
        return this;
    }
}
