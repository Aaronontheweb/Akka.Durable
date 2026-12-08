using System.Collections.Immutable;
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
        if (work.Inspect() is not StoredEffect issued)
            throw new Xunit.Sdk.XunitException("Only registered effects map their outcomes to commands.");
        var effect = definition.EffectFor(issued.Effect.GetType());
        var (state, context) = Recover();
        var delivery = new WorkDelivery("test/1", 1);
        var command = isAnswer
            ? (effect.Answer ?? throw new Xunit.Sdk.XunitException("The effect has no answer mapping."))
                .Map(issued.Effect, (answer, new WorkAnswer(context.UtcNow, delivery)))
            : (effect.GaveUp ?? throw new Xunit.Sdk.XunitException("The effect has no give-up mapping."))
                .Map(issued.Effect, new WorkGaveUp(reason, context.UtcNow, delivery));
        var decision = definition.Decide(state, command, context with { Work = delivery });
        return new DeciderOutcome<TState, TCommand, TEvent>(definition, state, decision);
    }
}

public sealed partial class DeciderOutcome<TState, TCommand, TEvent>
{
    /// <summary>The work issued by the decision.</summary>
    public ImmutableArray<WorkItem> Work => Handled.ToDecision().WorkItems();

    public bool RetryRequested => Handled.RetryRequested;

    /// <summary>Asserts that the decision issues this effect record.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> Issue<TEffect>(TEffect effect) where TEffect : notnull
    {
        Assert.Contains(Work, item => item.Inspect() is StoredEffect actual && Equals(actual.Effect, effect));
        return this;
    }

    /// <summary>Asserts that the decision asks the target this command.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> Ask<TTarget, TReply>(
        EntityTarget<TTarget> target, IReplies<TTarget, TReply> command) where TReply : notnull
    {
        var expected = (StoredAsk)target.Ask(command).Inspect();
        Assert.Contains(Work, item => item.Inspect() is StoredAsk actual &&
            actual.EntityType == expected.EntityType && actual.EntityId == expected.EntityId &&
            Equals(actual.Command, expected.Command));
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
        where TInput : notnull where TSignal : notnull where TOutcome : notnull =>
        AssertStart((StoredStart)workflow.Start(id, input).Inspect());

    private DeciderOutcome<TState, TCommand, TEvent> AssertStart(StoredStart expected)
    {
        Assert.Contains(Work, item => item.Inspect() is StoredStart actual &&
            actual.WorkflowType == expected.WorkflowType && actual.WorkflowId == expected.WorkflowId &&
            Equals(actual.Input, expected.Input));
        return this;
    }
}
