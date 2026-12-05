using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using Xunit;

namespace Akka.Durable.TestKit;

public sealed partial class DeciderScenario<TState, TCommand, TEvent>
{
    /// <summary>Decides a work answer against the state recovered from the scenario's events.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> WhenAnswered(WorkItem work, object? answer = null) =>
        WhenContinued(work, isAnswer: true, answer);

    /// <summary>Decides a work give-up against the state recovered from the scenario's events.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> WhenWorkGaveUp(WorkItem work) =>
        WhenContinued(work, isAnswer: false, answer: null);

    private DeciderOutcome<TState, TCommand, TEvent> WhenContinued(WorkItem work, bool isAnswer, object? answer)
    {
        ArgumentNullException.ThrowIfNull(work);
        var (state, context) = Recover();
        var continuations = work.Continuations;
        var method = isAnswer ? continuations.Then : continuations.GaveUp;
        if (method is null)
            throw new Xunit.Sdk.XunitException($"The work has no {(isAnswer ? "answer" : "give-up")} continuation.");
        var decision = WorkRuntime.Continue(method, state, continuations.Context, context, isAnswer && continuations.HasAnswer, answer);
        return new DeciderOutcome<TState, TCommand, TEvent>(definition, state, EnsureDeclared(decision));
    }
}

public sealed partial class DeciderOutcome<TState, TCommand, TEvent>
{
    /// <summary>The work issued by the decision.</summary>
    public ImmutableArray<WorkItem> Work => [.. Effects.Select(effect => effect.Value).OfType<WorkEffect>().Select(effect => effect.Work)];

    public bool RetryRequested => Handled.RetryRequested;

    /// <summary>Asserts that the decision calls the service with these arguments.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> Call<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] TService>(
        Expression<Func<TService, Task>> call)
    {
        var expected = ServiceCall.Capture(typeof(TService), call);
        Assert.Contains(Work, item => item.Request is CallRequest { Call: var actual } &&
            actual.ServiceType == expected.ServiceType && actual.Method == expected.Method &&
            actual.Arguments.SequenceEqual(expected.Arguments));
        return this;
    }

    /// <summary>Asserts that the decision asks the target this command.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> Ask<TTarget, TReply>(
        EntityTarget<TTarget> target, IReplies<TTarget, TReply> command) where TReply : notnull
    {
        Assert.Contains(Work, item => Equals(item.Request, target.Request(command)));
        return this;
    }

    /// <summary>Asserts that the decision signals the target with this value.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> Signal<TSignal>(WorkflowTarget<TSignal> target, TSignal signal)
    {
        Assert.Contains(Work, item => Equals(item.Request, target.Signal(signal).Request));
        return this;
    }

    /// <summary>Asserts that the decision starts the workflow at this id and with this input.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> Start<TInput, TWorkflowState, TSignal, TOutcome>(
        WorkflowDefinition<TInput, TWorkflowState, TSignal, TOutcome> definition, WorkflowId id, TInput input)
        where TInput : notnull where TWorkflowState : notnull where TSignal : notnull where TOutcome : notnull
    {
        Assert.Contains(Work, item => Equals(item.Request, definition.Start(id, input).Request));
        return this;
    }
}
