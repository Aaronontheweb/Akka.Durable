using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;

namespace Akka.Durable.TestKit;

/// <summary>Runs the step decision functions without starting a host.</summary>
public static class StepScenario
{
    public static StepScenario<TStep, TSignal, TAnswer, TOutcome> For<
        [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TStep,
        [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TSignal,
        [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TAnswer,
        [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TOutcome>(
        StepWorkflow<TStep, TSignal, TAnswer, TOutcome> workflow, IServiceProvider? services = null)
        where TStep : notnull where TSignal : notnull where TAnswer : notnull where TOutcome : notnull
    {
        workflow.Validate(services, EffectNames.ExplicitManifest);
        return new(workflow);
    }
}

public sealed class StepScenario<
    [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TStep,
    [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TSignal,
    [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TAnswer,
    [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TOutcome>
    where TStep : notnull where TSignal : notnull where TAnswer : notnull where TOutcome : notnull
{
    private readonly StepWorkflow<TStep, TSignal, TAnswer, TOutcome> _workflow;
    private readonly object? _step;
    private readonly ImmutableHashSet<string> _seen;
    private readonly DateTimeOffset _now;

    internal StepScenario(StepWorkflow<TStep, TSignal, TAnswer, TOutcome> workflow,
        object? step = null, ImmutableHashSet<string>? seen = null, DateTimeOffset? now = null) =>
        (_workflow, _step, _seen, _now) = (workflow, step, seen ?? ImmutableHashSet<string>.Empty, now ?? DateTimeOffset.UnixEpoch);

    public StepScenario<TStep, TSignal, TAnswer, TOutcome> Given(TStep step, params string[] seenSignalIds) =>
        new(_workflow, _workflow.StepCase(step), seenSignalIds.ToImmutableHashSet(StringComparer.Ordinal), _now);

    public StepScenario<TStep, TSignal, TAnswer, TOutcome> At(DateTimeOffset utcNow) =>
        new(_workflow, _step, _seen, utcNow);

    public StepScenarioResult<TStep, TOutcome> WhenStarted(TStep first)
    {
        var step = _workflow.StepCase(first);
        _workflow.Engine.RequireInitial(step);
        return Result(new(StepDecisionKind.Go, step));
    }

    public StepScenarioResult<TStep, TOutcome> WhenSignal(TSignal signal, string? id = null) =>
        Result(id is not null && _seen.Contains(id) ? new(StepDecisionKind.Ignore, null) :
            _workflow.Engine.Signal(Step, _workflow.SignalCase(signal), new(_now)));

    public StepScenarioResult<TStep, TOutcome> WhenAnswer(TAnswer answer) =>
        Result(_workflow.Engine.AnswerCase(Step, _workflow.AnswerCase(answer), new(_now)));

    /// <summary>Decides the outcome selected by a workflow signal acknowledgement.</summary>
    public StepScenarioResult<TStep, TOutcome> WhenAnswer(WorkItem work, WorkflowSignalStatus status)
    {
        ArgumentNullException.ThrowIfNull(work);
        if (work.Inspect() is not StoredSignal signal)
            throw new DurableTestException("Pass signal work to WhenAnswer with a WorkflowSignalStatus.");

        var step = Step;
        var (value, argument) = signal.OutcomeFor(status);
        return Result(value is null ? new StepContext(_now).Ignore() :
            _workflow.Engine.AnswerCase(step, _workflow.Engine.SignalOutcome(value, argument), new(_now)));
    }

    public StepScenarioResult<TStep, TOutcome> WhenWake() => Result(_workflow.Engine.Wake(Step, new(_now)));

    private object Step => _step ?? throw new DurableTestException("Call Given with a step before sending a signal, answer or wake.");

    private StepScenarioResult<TStep, TOutcome> Result(StepDecision decision)
    {
        var work = decision.Kind == StepDecisionKind.Go ? _workflow.Engine.Enter(decision.Value!).Work : [];
        return new(decision, work, _workflow.StepCase, _workflow.OutcomeCase);
    }
}

public sealed class StepScenarioResult<TStep, TOutcome>
{
    private readonly StepDecision _decision;
    private readonly Func<TStep, object> _step;
    private readonly Func<TOutcome, object> _outcome;

    internal StepScenarioResult(StepDecision decision, IReadOnlyList<WorkItem> work, Func<TStep, object> step,
        Func<TOutcome, object> outcome) =>
        (_decision, Work, _step, _outcome) = (decision, work, step, outcome);

    public IReadOnlyList<WorkItem> Work { get; }

    public StepScenarioResult<TStep, TOutcome> ThenMovedTo(TStep step) => Check(StepDecisionKind.Go, _step(step));
    public StepScenarioResult<TStep, TOutcome> ThenStayedWith(TStep step) => Check(StepDecisionKind.Stay, _step(step));
    public StepScenarioResult<TStep, TOutcome> ThenFinishedWith(TOutcome outcome) => Check(StepDecisionKind.Finish, _outcome(outcome));
    public StepScenarioResult<TStep, TOutcome> ThenIgnored() => Check(StepDecisionKind.Ignore, null);

    public StepScenarioResult<TStep, TOutcome> ThenIssued(params object[] effects)
    {
        TestAssertions.Sequence(effects, Work.Select(item =>
            item.Request is EffectRequest effect ? effect.Effect : item.Inspect()).ToArray());
        return this;
    }

    private StepScenarioResult<TStep, TOutcome> Check(StepDecisionKind kind, object? value)
    {
        if (_decision.Kind != kind || !Equals(_decision.Value, value))
            throw new DurableTestException($"Expected {kind} {TestAssertions.Display(value)}. " +
                $"Actual: {_decision.Kind} {TestAssertions.Display(_decision.Value)}.");
        return this;
    }
}
