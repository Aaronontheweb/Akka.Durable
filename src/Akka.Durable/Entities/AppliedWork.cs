using System.Collections.Immutable;

namespace Akka.Durable;

/// <summary>The entity identity and time of the decision that produced a new batch of events.</summary>
public readonly record struct AppliedContext<TCommand, TEvent>(
    EntityId EntityId,
    EntityTypeName EntityType,
    DateTimeOffset UtcNow)
{
    /// <summary>Starts an empty list of work to record with the batch.</summary>
    public AppliedWork<TCommand, TEvent> None() => default;
}

/// <summary>Work to record with a new event batch. Each method returns a new value.</summary>
public readonly struct AppliedWork<TCommand, TEvent>
{
    private readonly Handled<TCommand, TEvent>? _work;

    private AppliedWork(Handled<TCommand, TEvent> work) => _work = work;

    private Handled<TCommand, TEvent> Work => _work ?? Decisions.None<TCommand, TEvent>();

    internal ImmutableArray<EntityEffect> Effects => _work?.Effects ?? [];

    /// <summary>Records an effect for the entity's registered handler.</summary>
    public AppliedWork<TCommand, TEvent> Execute<TEffect>(TEffect effect) where TEffect : notnull =>
        new(Work.Execute(effect));

    /// <summary>Records a request to start the named workflow instance.</summary>
    public AppliedWork<TCommand, TEvent> Start<TInput, TState, TFact, TOutcome>(
        WorkflowDefinition<TInput, TState, TFact, TOutcome> workflow, WorkflowId id, TInput input)
        where TInput : notnull
        where TState : notnull
        where TFact : notnull
        where TOutcome : notnull =>
        new(Work.Start(workflow, id, input));

    /// <summary>Records a request to deliver a fact to the named workflow instance.</summary>
    public AppliedWork<TCommand, TEvent> Notify<TInput, TState, TFact, TOutcome>(
        WorkflowDefinition<TInput, TState, TFact, TOutcome> workflow, WorkflowId id, TFact fact)
        where TInput : notnull
        where TState : notnull
        where TFact : notnull
        where TOutcome : notnull =>
        new(Work.Notify(workflow, id, fact));

    /// <summary>Records a request to stop the named workflow instance.</summary>
    public AppliedWork<TCommand, TEvent> Cancel<TInput, TState, TFact, TOutcome>(
        WorkflowDefinition<TInput, TState, TFact, TOutcome> workflow, WorkflowId id, string by, string reason)
        where TInput : notnull
        where TState : notnull
        where TFact : notnull
        where TOutcome : notnull =>
        new(Work.Cancel(workflow, id, by, reason));
}
