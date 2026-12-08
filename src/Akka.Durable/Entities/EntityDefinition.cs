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
    /// <summary>The durable step ID of a workflow ask. Use it to recognize redelivery when a reply can be lost.</summary>
    public string? DeliveryId { get; init; }

    public Handled<TCommand, TEvent> Persist(params TEvent[] events) =>
        Decisions.Persist<TCommand, TEvent>(events);

    public Handled<TCommand, TEvent> None() =>
        Decisions.None<TCommand, TEvent>();

    /// <summary>Starts a decision that records work.</summary>
    public Handled<TCommand, TEvent> Then(params WorkItem[] work) => None().Then(work);

    /// <summary>Starts a decision that schedules a command once.</summary>
    public Handled<TCommand, TEvent> Schedule(string key, TimeSpan delay, TCommand message) =>
        None().Schedule(key, delay, message);

    /// <summary>Starts a decision that schedules a recurring command.</summary>
    public Handled<TCommand, TEvent> Schedule(string key, TimeSpan initialDelay, TimeSpan interval, TCommand message) =>
        None().Schedule(key, initialDelay, interval, message);

    /// <summary>Starts a decision that sends the command's declared reply.</summary>
    public Handled<TCommand, TEvent> Reply<TReply>(IReplies<TCommand, TReply> request, TReply reply)
        where TReply : notnull => None().Reply(request, reply);

    public Ignored Ignore() => Decisions.Ignore();
    public NotHandled Unhandled() => Decisions.Unhandled();
    public Stashed Stash() => Decisions.Stash();

    /// <summary>The delivery that produced this command, when it came from the work runtime.</summary>
    public WorkDelivery? Work { get; init; }

    /// <summary>Asks for another attempt of the same work when deciding its answer.</summary>
    public Handled<TCommand, TEvent> RetryLater() => None() with { RetryRequested = true };
}

/// <summary>An entity type: its name, its first state, and the two functions that are its behavior.</summary>
/// <param name="TypeName">The entity type's name. It names the shard region and starts every persistence id.</param>
/// <param name="InitialState">The state of an entity that has no events yet.</param>
/// <param name="Decide">What a command means in a state: the events to persist and the effects to run.</param>
/// <param name="Evolve">The state after an event.</param>
/// <param name="Options">Settings of the entity type: shards, passivation, snapshots, the time limit of an effect.</param>
public sealed record EntityDefinition<TState, TCommand, TEvent>(
    EntityTypeName TypeName,
    Func<EntityId, TState> InitialState,
    Func<TState, TCommand, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> Decide,
    Func<TState, TEvent, TState> Evolve,
    EntityOptions? Options = null)
{
    /// <summary>Addresses an entity of this type for durable work.</summary>
    public EntityTarget<TCommand> At(EntityId id) => new(TypeName, id);

    internal ImmutableDictionary<Type, EffectRegistration<TState, TCommand>> Effects { get; init; } =
        ImmutableDictionary<Type, EffectRegistration<TState, TCommand>>.Empty;

    internal EffectRegistration<TState, TCommand> EffectFor(Type type) =>
        Effects.TryGetValue(type, out var effect) ? effect :
            throw new InvalidOperationException($"Entity [{TypeName.Value}] has no effect handler for {type}. " +
                $"Add .Effect((YourService service, {type.Name} effect) => ...) to its definition.");

    internal bool IsWorkCommand(object? command)
    {
        if (command is System.Runtime.CompilerServices.IUnion union) command = union.Value;
        return Effects.Values.Any(effect => effect.Answer?.CommandType.IsInstanceOfType(command) == true ||
            effect.GaveUp?.CommandType.IsInstanceOfType(command) == true);
    }

    internal ImmutableDictionary<Type, Func<object, TCommand>> Accepted { get; init; } =
        ImmutableDictionary<Type, Func<object, TCommand>>.Empty;

    /// <summary>Declares how an incoming message of another type becomes one of this entity's commands.</summary>
    public EntityDefinition<TState, TCommand, TEvent> Accepts<TMessage>(Func<TMessage, TCommand> wrap)
        where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(wrap);
        return this with { Accepted = Accepted.SetItem(typeof(TMessage), message => wrap((TMessage)message)) };
    }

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

    /// <summary>The positive time budget for one work attempt.</summary>
    public TimeSpan WorkTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Age of failing work at its first alert.</summary>
    public TimeSpan FirstWorkAlertAfter { get; init; } = TimeSpan.FromMinutes(10);

    /// <summary>Time between alerts while a work request keeps failing.</summary>
    public TimeSpan WorkAlertInterval { get; init; } = TimeSpan.FromHours(1);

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
