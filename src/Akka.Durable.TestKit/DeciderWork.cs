using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;

namespace Akka.Durable.TestKit;

public sealed partial class DeciderScenario<TState, TCommand, TEvent>
{
    /// <summary>Decides a work answer against the state recovered from the scenario's events.</summary>
    /// <remarks>The answer must match the result type declared by the effect registration.</remarks>
    public DeciderOutcome<TState, TCommand, TEvent> WhenAnswered<TResult>(WorkItem work, TResult answer) =>
        WhenContinued(work, isAnswer: true, answer, default, typeof(TResult));

    /// <summary>Decides a successful completion for work whose handler returns no result.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> WhenAnswered(WorkItem work) =>
        WhenContinued(work, isAnswer: true, answer: null, default);

    /// <summary>Decides a work give-up against the state recovered from the scenario's events.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> WhenWorkGaveUp(WorkItem work) =>
        WhenWorkGaveUp(work, WorkGiveUpReason.RetriesExhausted);

    /// <summary>Decides a work give-up with the given reason.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> WhenWorkGaveUp(WorkItem work, WorkGiveUpReason reason) =>
        WhenContinued(work, isAnswer: false, answer: null, reason);

    private DeciderOutcome<TState, TCommand, TEvent> WhenContinued(
        WorkItem work, bool isAnswer, object? answer, WorkGiveUpReason reason, Type? suppliedType = null)
    {
        ArgumentNullException.ThrowIfNull(work);
        var (state, context) = Recover();
        var delivery = new WorkDelivery("test/1", 1);
        context = context with { Work = delivery };
        var stored = work.Inspect();
        if (stored is StoredSignal signal && isAnswer && answer is WorkflowSignalStatus status)
        {
            var (value, argument) = signal.OutcomeFor(status);
            return CheckDecision(state, value is null ? context.Ignore() :
                _definition.DecideOutcome(state, _definition.ConvertSignalOutcome(value, argument), context));
        }

        if (stored is not StoredEffect issued)
            throw new DurableTestException("Pass a WorkflowSignalStatus to WhenAnswered for a signal, or use a registered effect.");
        var effect = _definition.EffectFor(issued.Effect.GetType());
        var outcome = isAnswer
            ? MapAnswer(effect, issued.Effect, answer, suppliedType)
            : (effect.GaveUp ?? throw new DurableTestException(
                $"Effect {effect.EffectType} has no give-up mapping. Add gaveUp: to the Effect registration."))
                (issued.Effect, new WorkGaveUp(reason, context.UtcNow, delivery));
        var decision = _definition.DecideOutcome(state, outcome, context);
        return CheckDecision(state, decision);
    }

    private static object MapAnswer(EffectRegistration<TState> effect, object payload, object? answer, Type? suppliedType)
    {
        var map = effect.Answer ?? throw new DurableTestException(
            $"Effect {effect.EffectType} has no answer mapping. Add answer: to the Effect registration.");
        if (effect.ResultType is { } expected)
        {
            var actual = answer?.GetType() ?? suppliedType;
            if (actual is null || !expected.IsAssignableFrom(actual))
                throw new ArgumentException($"Effect {effect.EffectType.FullName} expects an answer of type {expected}. " +
                    $"Received {(actual is null ? "no result" : $"{answer ?? "null"} ({actual})")}.", nameof(answer));
        }
        else if (suppliedType is not null)
        {
            throw new ArgumentException($"Effect {effect.EffectType.FullName} has no answer value. " +
                "Call WhenAnswered with just the work item.", nameof(answer));
        }
        return map(payload, answer);
    }
}

public sealed partial class DeciderOutcome<TState, TCommand, TEvent>
{
    /// <summary>The work issued by the decision.</summary>
    public ImmutableArray<WorkItem> Work => Decision.WorkItems();

    /// <summary>Asserts that the decision issues no durable work.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> ThenNoWork()
    {
        TestAssertions.Sequence([], Work.Select(item => item.Inspect()));
        return this;
    }

    /// <summary>Returns the only work item issued for the given effect type.</summary>
    public WorkItem SingleEffect<TEffect>() where TEffect : notnull
    {
        var matching = Work.Where(item => item.Request is EffectRequest issued && issued.Effect.GetType() == typeof(TEffect)).ToArray();
        return matching.Length == 1 ? matching[0] : throw new DurableTestException(
            $"Expected one effect of type {typeof(TEffect)}. Found {matching.Length}. Work: {TestAssertions.Display(Work.Select(item => item.Inspect()))}.");
    }

    public bool RetryRequested => Handled.RetryRequested;

    /// <summary>Asserts that the decision issues this effect record.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> Issue<TEffect>(TEffect effect) where TEffect : notnull
    {
        TestAssertions.Contains<object>(effect, Work.Select(item => item.Inspect()).OfType<StoredEffect>().Select(actual => actual.Effect));
        return this;
    }

    /// <summary>Asserts that the decision asks the target this command.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> Ask<[DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TTarget, TReply>(
        EntityTarget<TTarget> target, IReplies<TTarget, TReply> command) where TReply : notnull
    {
        var expected = (StoredAsk)target.Ask(command).Inspect();
        TestAssertions.Contains((expected.EntityType, expected.EntityId, expected.Command),
            Work.Select(item => item.Inspect()).OfType<StoredAsk>().Select(actual => (actual.EntityType, actual.EntityId, actual.Command)));
        return this;
    }

    /// <summary>Asserts that the decision signals the target with this value.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> Signal<TSignal>(WorkflowTarget<TSignal> target, TSignal signal)
    {
        var expected = (StoredSignal)target.Signal(signal).Inspect();
        TestAssertions.Contains((expected.WorkflowType, expected.WorkflowId, expected.Signal),
            Work.Select(item => item.Inspect()).OfType<StoredSignal>().Select(actual => (actual.WorkflowType, actual.WorkflowId, actual.Signal)));
        return this;
    }

    /// <summary>Asserts that the decision starts the workflow at this id and with this input.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> Start<TInput, TSignal, TOutcome>(
        WorkflowType<TInput, TSignal, TOutcome> workflow, WorkflowId id, TInput input)
        where TInput : notnull where TSignal : notnull where TOutcome : notnull =>
        AssertStart((StoredStart)workflow.Start(id, input).Inspect());

    /// <summary>Asserts that the decision starts a step workflow at this id and with this initial step.</summary>
    public DeciderOutcome<TState, TCommand, TEvent> Start<
        [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TStep,
        [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TSignal,
        [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TAnswer,
        [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TOutcome>(
        StepWorkflow<TStep, TSignal, TAnswer, TOutcome> workflow, WorkflowId id, TStep initial)
        where TStep : notnull where TSignal : notnull where TAnswer : notnull where TOutcome : notnull =>
        AssertStart((StoredStart)workflow.Start(id, initial).Inspect());

    private DeciderOutcome<TState, TCommand, TEvent> AssertStart(StoredStart expected)
    {
        TestAssertions.Contains((expected.WorkflowType, expected.WorkflowId, expected.Input),
            Work.Select(item => item.Inspect()).OfType<StoredStart>().Select(actual => (actual.WorkflowType, actual.WorkflowId, actual.Input)));
        return this;
    }
}
