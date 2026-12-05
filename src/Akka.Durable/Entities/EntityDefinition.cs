using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;

namespace Akka.Durable;

/// <summary>
/// Name of the ShardRegion that will be hosting and running this entity.
/// </summary>
public readonly record struct EntityTypeName(string Value);

/// <summary>
/// Inputs to a decision, plus factories for building one.
/// </summary>
/// <remarks>
/// This is an immutable value: the factory methods only construct decision values and
/// perform no IO, so Decide remains a pure function of (state, command, context).
/// The factories exist to bind <typeparamref name="TCommand"/> and <typeparamref name="TEvent"/>
/// without explicit type arguments. Scheduled messages are constrained to <typeparamref name="TCommand"/>.
/// </remarks>
public readonly record struct DecisionContext<TState, TCommand, TEvent>(
    EntityId EntityId,
    EntityTypeName EntityType,
    DateTimeOffset UtcNow)
{
    /// <summary>
    /// The effect handlers registered with <c>AddEffectHandler</c>, with their retry policies. Set by the host. The
    /// workflow host reads a piece of work's policy here. Null outside a host: no work has a policy.
    /// </summary>
    internal EffectRoutes? Routes { get; init; }

    public Handled<TCommand, TEvent> Persist(params TEvent[] events) =>
        Decisions.Persist<TCommand, TEvent>(events);

    public Handled<TCommand, TEvent> None() =>
        Decisions.None<TCommand, TEvent>();

    public Ignored Ignore() => Decisions.Ignore();
    public NotHandled Unhandled() => Decisions.Unhandled();
    public Stashed Stash() => Decisions.Stash();
}

/// <summary>An entity type: its name, its first state, and the two functions that are its behavior.</summary>
/// <param name="TypeName">The entity type's name. It names the shard region and starts every persistence id.</param>
/// <param name="InitialState">The state of an entity that has no events yet.</param>
/// <param name="Decide">What a command means in a state: the events to persist and the effects to run.</param>
/// <param name="Evolve">The state after an event.</param>
/// <param name="Options">Settings of the entity type: shards, passivation, snapshots, the time limit of an effect.</param>
/// <param name="GaveUp">
/// The command <c>Decide</c> gets when an effect issued with <c>Execute</c> gets no answer. One function for all the
/// effects of the entity. <see cref="WorkGaveUp.Work"/> is the effect that was issued, so the function, or
/// <c>Decide</c>, can tell the effects apart. <see cref="WorkGaveUp.Reason"/> is <see cref="GaveUpReason.Failed"/>,
/// <see cref="GaveUpReason.TimedOut"/>, <see cref="GaveUpReason.Interrupted"/> after a restart, or
/// <see cref="GaveUpReason.RetriesExhausted"/>.
/// </param>
/// <remarks>
/// <para>An entity that issues an effect with <c>Execute</c> needs <paramref name="GaveUp"/>. When the host starts,
/// an entity type that has an effect handler registered for its command type and no <paramref name="GaveUp"/> fails
/// the start. An <c>Execute</c> by an entity type with no <paramref name="GaveUp"/> is refused before anything is
/// written.</para>
/// <para>The function is on the definition, not on the effect and not on the call, so it still works after a
/// restart, when the library has only the journaled effect. A workflow's definition has the same function, with the
/// same name.</para>
/// <para>The give-up of a <c>Notify</c> or a <c>Cancel</c> of a workflow goes to the <c>gaveUp</c> function of its
/// <c>Uses</c> declaration, not to this one.</para>
/// </remarks>
public sealed record EntityDefinition<TState, TCommand, TEvent>(
    EntityTypeName TypeName,
    Func<EntityId, TState> InitialState,
    Func<TState, TCommand, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> Decide,
    Func<TState, TEvent, TState> Evolve,
    EntityOptions? Options = null,
    Func<WorkGaveUp, TCommand>? GaveUp = null)
{
    private Func<TState, ImmutableArray<TEvent>, TState, AppliedContext<TCommand, TEvent>, AppliedWork<TCommand, TEvent>>?
        BatchWork { get; init; }

    /// <summary>
    /// Derives work once from each new nonempty batch of events. The callback sees the state before the batch,
    /// the events in order, the state after the batch, and the decision's identity and time.
    /// </summary>
    /// <remarks>
    /// The callback is pure. Its work is prepared before the write and recorded with the events.
    /// The entity dispatches the work before sending the decision's reply. Recovery folds events
    /// with <see cref="Evolve"/> and resumes work from the journal without calling the callback.
    /// </remarks>
    /// <exception cref="InvalidOperationException">The definition already has an OnApplied callback.</exception>
    public EntityDefinition<TState, TCommand, TEvent> OnApplied(
        Func<TState, ImmutableArray<TEvent>, TState, AppliedContext<TCommand, TEvent>, AppliedWork<TCommand, TEvent>> work)
    {
        ArgumentNullException.ThrowIfNull(work);
        if (BatchWork is not null)
            throw new InvalidOperationException($"Entity type [{TypeName.Value}] already declares OnApplied.");
        return this with { BatchWork = work };
    }

    /// <summary>
    /// Returns the complete decision for a command, including any work derived with <see cref="OnApplied"/>.
    /// </summary>
    /// <remarks>
    /// The host uses this method before writing. You can also use it to inspect a decision without running
    /// the host. It performs no I/O. A decision without events is returned as supplied by <see cref="Decide"/>.
    /// </remarks>
    public Decision<TCommand, TEvent> DecideForWrite(
        TState before, TCommand command, DecisionContext<TState, TCommand, TEvent> ctx)
    {
        var decision = Decide(before, command, ctx);
        if (BatchWork is not { } derive || decision is not Handled<TCommand, TEvent> handled ||
            handled.Events.IsDefaultOrEmpty)
            return decision;

        var after = handled.Events.Aggregate(before, Evolve);
        var work = derive(before, handled.Events, after, new(ctx.EntityId, ctx.EntityType, ctx.UtcNow)).Effects;
        if (work.IsDefaultOrEmpty) return decision;

        var effects = handled.Effects;
        if (effects.IsDefaultOrEmpty) return handled with { Effects = work };

        var insertAt = 0;
        while (insertAt < effects.Length && effects[insertAt] is not (ReplyEffect or StopEffect))
            insertAt++;
        return handled with { Effects = effects.InsertRange(insertAt, work) };
    }

    /// <summary>
    /// The library's own work after recovery, for the workflow host: the give-ups of work that was interrupted.
    /// </summary>
    internal Func<TState, DecisionContext<TState, TCommand, TEvent>, Handled<TCommand, TEvent>>? AfterRecovery { get; init; }

    internal ImmutableDictionary<Type, Func<object, TCommand>> Accepted { get; init; } =
        ImmutableDictionary<Type, Func<object, TCommand>>.Empty;

    /// <summary>
    /// Declares how a message of another type becomes one of this entity's commands. Needed for the replies
    /// of entities this one talks to with <c>Send</c>: they arrive as the other entity's reply type.
    /// </summary>
    /// <remarks>
    /// The table lives on the definition rather than on each send so that it survives a restart. The reply
    /// to a command sent before a restart is wrapped the same way.
    /// </remarks>
    public EntityDefinition<TState, TCommand, TEvent> Accepts<TMessage>(Func<TMessage, TCommand> wrap)
        where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(wrap);
        return this with { Accepted = Accepted.SetItem(typeof(TMessage), message => wrap((TMessage)message)) };
    }

    internal ImmutableDictionary<WorkflowTypeName, WorkflowUse> Used { get; init; } =
        ImmutableDictionary<WorkflowTypeName, WorkflowUse>.Empty;

    /// <summary>
    /// Declares a workflow type this entity may start from a decision.
    /// </summary>
    /// <remarks>
    /// <para>When the host starts, every workflow type an entity uses must be hosted in the same actor system with
    /// <c>WithDurableWorkflow</c>. If one is not, the host fails to start with an error that names both types. The
    /// order of the registrations does not matter.</para>
    /// <para>A decision that calls a workflow type not declared here does not reach it: the call is not journaled and
    /// the entity logs an error. <c>DeciderScenario</c> fails the test.</para>
    /// <para>To also notify or cancel the workflow, use the overload with <c>told</c> and <c>gaveUp</c>.</para>
    /// </remarks>
    public EntityDefinition<TState, TCommand, TEvent> Uses<TInput, TWorkflowState, TFact, TOutcome>(
        WorkflowDefinition<TInput, TWorkflowState, TFact, TOutcome> workflow)
        where TInput : notnull
        where TWorkflowState : notnull
        where TFact : notnull
        where TOutcome : notnull
    {
        ArgumentNullException.ThrowIfNull(workflow);
        return this with
        {
            Used = Used.SetItem(workflow.TypeName, WorkflowUse.Of<TCommand, TInput, TWorkflowState, TFact, TOutcome>(workflow, null, null)),
        };
    }

    /// <summary>
    /// Declares a workflow type this entity may start, notify and cancel from a decision, and how the answer of a
    /// <c>Notify</c> or <c>Cancel</c>, or its give-up, becomes one of this entity's commands.
    /// </summary>
    /// <param name="workflow">The workflow type's definition.</param>
    /// <param name="told">
    /// Turns the workflow's answer to a <c>Notify</c> or a <c>Cancel</c> into one of this entity's commands:
    /// <see cref="Delivered"/>, <see cref="Held"/>, <see cref="WorkflowNotStarted"/> or <see cref="AlreadyFinished{TOutcome}"/>.
    /// </param>
    /// <param name="gaveUp">
    /// Turns a <c>Notify</c> or <c>Cancel</c> that got no answer into one of this entity's commands. Its
    /// <see cref="WorkGaveUp.Work"/> is the <see cref="NotifyWorkflow"/> or <see cref="CancelWorkflow"/>. The reason is
    /// <see cref="GaveUpReason.Failed"/>, <see cref="GaveUpReason.TimedOut"/> or, after a restart,
    /// <see cref="GaveUpReason.Interrupted"/>. The fact may have been journaled.
    /// </param>
    /// <remarks>
    /// The functions live on the definition, not on the call, so they still work after a restart, when the library
    /// has only the journaled call.
    /// </remarks>
    public EntityDefinition<TState, TCommand, TEvent> Uses<TInput, TWorkflowState, TFact, TOutcome>(
        WorkflowDefinition<TInput, TWorkflowState, TFact, TOutcome> workflow,
        Func<DeliveryResult<TOutcome>, TCommand> told,
        Func<WorkGaveUp, TCommand> gaveUp)
        where TInput : notnull
        where TWorkflowState : notnull
        where TFact : notnull
        where TOutcome : notnull
    {
        ArgumentNullException.ThrowIfNull(workflow);
        ArgumentNullException.ThrowIfNull(told);
        ArgumentNullException.ThrowIfNull(gaveUp);
        return this with
        {
            Used = Used.SetItem(workflow.TypeName, WorkflowUse.Of(workflow, told, gaveUp)),
        };
    }

    /// <summary>True when the definition declares the workflow type <paramref name="call"/> addresses.</summary>
    internal bool Declares(IWorkflowCall call) => Used.TryGetValue(call.Workflow, out var use) && use.Matches(call);

    internal bool TryAccept(object message, [MaybeNullWhen(false)] out TCommand command)
    {
        if (Accepted.TryGetValue(message.GetType(), out var exact))
        {
            command = exact(message);
            return true;
        }

        foreach (var (type, wrap) in Accepted)
        {
            if (!type.IsInstanceOfType(message)) continue;
            command = wrap(message);
            return true;
        }

        command = default;
        return false;
    }
}

public sealed record EntityOptions
{
    /// <summary>
    /// Default implementation of how we generate persistence ids-per-entity
    /// </summary>
    public static readonly Func<EntityId, EntityTypeName, string> DefaultPersistenceIdFactory =
        (id, name) => $"{name.Value}-{id.Value}";

    // Optional override. Otherwise derived from TypeName + EntityId.
    public Func<EntityId, EntityTypeName, string> PersistenceIdFactory
    { get; init; } = DefaultPersistenceIdFactory;

    /// <summary>
    /// Number of shards the entity type is spread across in sharded mode. Defaults to 100.
    /// </summary>
    /// <remarks>
    /// <para>Entity IDs are hashed onto this many shards, so every node that hosts the entity type must use
    /// the same value. It lives on the entity definition, which every node shares, for that reason.</para>
    /// <para>Changing it after deployment moves entities to different shards: roll it out with a full
    /// cluster restart, not a rolling upgrade.</para>
    /// <para>Ignored when the entity type is hosted locally.</para>
    /// </remarks>
    public int NumberOfShards { get; init; } = 100;

    /// <summary>
    /// Time budget for one <c>Execute</c> handler call, and the default for <c>Run</c> effects.
    /// Must be positive: registering an entity or workflow with zero or a negative value throws
    /// <see cref="ArgumentOutOfRangeException"/>.
    /// </summary>
    public TimeSpan EffectTimeout { get; init; } =
        TimeSpan.FromSeconds(30);

    /// <summary>
    /// How long an entity may go without receiving a message before its host passivates it
    /// (stops its actor; the next message reactivates it from the journal). Defaults to 2 minutes,
    /// matching Akka.Cluster.Sharding's <c>passivate-idle-entity-after</c> default.
    /// </summary>
    /// <remarks>
    /// <para>Set to <see cref="TimeSpan.Zero"/> to disable idle passivation; any non-positive value
    /// disables it.</para>
    /// <para>Applies in both hosting modes, and it is the only setting for idle passivation. In sharded
    /// mode it becomes the idle timeout of the shard region. Sharding never passivates idle entities
    /// while remember-entities is enabled.</para>
    /// </remarks>
    public TimeSpan PassivateIdleAfter { get; init; } = TimeSpan.FromMinutes(2);

    // Snapshot and retention policy
    public int SnapshotEvery { get; init; } = 100;
    public int KeepSnapshots { get; init; } = 2;
    public bool DeleteEventsOnSnapshot { get; init; } = false;

    // Optional Akka.Persistence plugin overrides
    public string? JournalPluginId { get; init; }
    public string? SnapshotPluginId { get; init; }

    /// <summary>
    /// Skip journal entries that are not of the entity's event type during recovery, logging an error for
    /// each, instead of failing recovery. Off by default.
    /// </summary>
    /// <remarks>
    /// <para>By default an unrecognized entry stops recovery, so the entity never runs with silently missing
    /// state. Enabling this keeps an entity with a poisoned journal available at the cost of the skipped
    /// entries' changes.</para>
    /// <para>For targeted repair, bind an <c>IReadEventAdapter</c> to the journal instead: it can drop an entry
    /// or replace it with a valid event before the entity sees it.</para>
    /// <para>Snapshots are never skipped: replay resumes after a snapshot, so skipping one would lose every
    /// event it covers.</para>
    /// </remarks>
    public bool SkipUnrecognizedJournalEntries { get; init; }

    public EntityOptions WithPersistenceId(
        Func<EntityId, EntityTypeName, string> factory) =>
        this with { PersistenceIdFactory = factory };

    public static readonly EntityOptions Default = new();
}
