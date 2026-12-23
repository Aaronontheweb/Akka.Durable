using Akka.Actor;
using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Runtime.CompilerServices;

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
    public Decision<TCommand, TEvent> Persist(params TEvent[] events) =>
        Decisions.Persist<TCommand, TEvent>(events);

    public Decision<TCommand, TEvent> None() =>
        Decisions.None<TCommand, TEvent>();

    /// <summary>Starts a decision that records work.</summary>
    public Decision<TCommand, TEvent> Then(params WorkItem[] work) => None().Then(work);

    /// <summary>Starts a decision that schedules a command once.</summary>
    public Decision<TCommand, TEvent> Schedule(string key, TimeSpan delay, TCommand message) =>
        None().Schedule(key, delay, message);

    /// <summary>Starts a decision that schedules a recurring command.</summary>
    public Decision<TCommand, TEvent> Schedule(string key, TimeSpan initialDelay, TimeSpan interval, TCommand message) =>
        None().Schedule(key, initialDelay, interval, message);

    /// <summary>Starts a decision that sends the command's declared reply.</summary>
    public Decision<TCommand, TEvent> Reply<TReply>(IReplies<TCommand, TReply> request, TReply reply)
        where TReply : notnull => None().Reply(request, reply);

    /// <inheritdoc cref="Handled{TCommand,TEvent}.Fail"/>
    public Decision<TCommand, TEvent> Fail(string reason) => None().Fail(reason);

    public Decision<TCommand, TEvent> Ignore() => Decisions.Ignore();
    public Decision<TCommand, TEvent> Unhandled() => Decisions.Unhandled();
    public Decision<TCommand, TEvent> Stash() => Decisions.Stash();

    /// <summary>The delivery that produced this effect outcome.</summary>
    public WorkDelivery? Work { get; init; }

    /// <summary>Asks for another attempt of the same work when deciding its answer.</summary>
    public Decision<TCommand, TEvent> RetryLater() => Decisions.None<TCommand, TEvent>() with { RetryRequested = true };
}

/// <summary>An entity type: its name, its first state, and the two functions that are its behavior.</summary>
public record EntityDefinition<TState, [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TCommand, TEvent>
{
    /// <summary>Defines an entity and registers its acknowledgement-only effects.</summary>
    public EntityDefinition(
        EntityTypeName TypeName,
        Func<EntityId, TState> InitialState,
        Func<TState, TCommand, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> Decide,
        Func<TState, TEvent, TState> Evolve,
        EntityOptions? Options = null,
        Func<EffectBuilder<TState>, EffectBuilder<TState>>? effects = null)
    {
        (this.TypeName, this.InitialState, this.Decide, this.Evolve, this.Options) =
            (TypeName, InitialState, Decide, Evolve, Options);
        if (effects is not null)
            Effects = effects(new EffectBuilder<TState>(TypeName)).Effects;
    }

    /// <summary>The entity type's name. It names the shard region and starts every persistence id.</summary>
    public EntityTypeName TypeName { get; init; }

    /// <summary>The state of an entity that has no events yet.</summary>
    public Func<EntityId, TState> InitialState { get; init; }

    /// <summary>What a command means in a state.</summary>
    public Func<TState, TCommand, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> Decide { get; init; }

    /// <summary>The state after an event.</summary>
    public Func<TState, TEvent, TState> Evolve { get; init; }

    /// <summary>The entity type's settings.</summary>
    public EntityOptions? Options { get; init; }

    public void Deconstruct(
        out EntityTypeName TypeName,
        out Func<EntityId, TState> InitialState,
        out Func<TState, TCommand, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> Decide,
        out Func<TState, TEvent, TState> Evolve,
        out EntityOptions? Options) =>
        (TypeName, InitialState, Decide, Evolve, Options) = (this.TypeName, this.InitialState, this.Decide, this.Evolve, this.Options);

    /// <summary>Addresses an entity of this type for durable work.</summary>
    public EntityTarget<TCommand> At(EntityId id) => new(TypeName, id);

    /// <summary>
    /// A reference to one entity of this type in a started host. It carries headers like an injected
    /// <see cref="IDurableEntityRefs{TCommand,TState,TEvent}"/>. Inject that interface in application code.
    /// </summary>
    public IDurableEntityRef<TCommand, TState, TEvent> Ref(ActorSystem system, EntityId id)
    {
        ArgumentNullException.ThrowIfNull(system);
        var route = WorkTargetRoute.Get(system, workflow: false, TypeName.Value);
        if (route.Protocol != typeof(TCommand))
            throw new InvalidOperationException($"Entity '{TypeName.Value}' is hosted with a different protocol.");
        return new EntityRef<TCommand, TState, TEvent>(id, route.Actor, system, route.Headers ?? HeaderPropagation.None);
    }

    internal ImmutableDictionary<Type, EffectRegistration<TState>> Effects { get; init; } =
        ImmutableDictionary<Type, EffectRegistration<TState>>.Empty;

    /// <summary>The effects registered on this definition.</summary>
    public IEnumerable<RegisteredEffect> RegisteredEffects => Effects.Values.Select(effect => effect.Inspect());

    /// <summary>Finds the registration for the exact effect type, or returns null if it is absent.</summary>
    public RegisteredEffect? FindRegisteredEffect<TEffect>() where TEffect : notnull =>
        Effects.GetValueOrDefault(typeof(TEffect))?.Inspect();

    /// <summary>Finds the registration for the exact effect type, or returns null if it is absent.</summary>
    /// <remarks>Use this overload when the type is known only at run time, such as the type of an issued effect.</remarks>
    public RegisteredEffect? FindRegisteredEffect(Type effectType)
    {
        ArgumentNullException.ThrowIfNull(effectType);
        return Effects.GetValueOrDefault(effectType)?.Inspect();
    }

    internal EffectRegistration<TState> EffectFor(Type type) =>
        Effects.TryGetValue(type, out var effect) ? effect : throw new InvalidOperationException(MissingHandler(type));

    private string MissingHandler(Type type) => $"Entity [{TypeName.Value}] has no effect handler for {type}. " +
        $"Add effects: e => e.Effect((EffectContext context, YourService service, {type.Name} effect) => ...) to the entity constructor.";

    internal void ValidateEffects(bool requireExplicitNames)
    {
        foreach (var effect in Effects.Values)
        {
            effect.Validate(TypeName);
            if (requireExplicitNames && EffectNames.ExplicitManifest(effect.EffectType) is null)
                throw new InvalidOperationException(EffectNames.MissingManifest(effect.EffectType));
        }
    }

    internal IEnumerable<string> FindRegistrationProblems(IServiceProvider? services)
    {
        var issued = EntityWorkTypes.IssuedBy(Decide.Method);
        if (OutcomeMethod is { } onOutcome)
            issued = issued.Concat(EntityWorkTypes.IssuedBy(onOutcome));
        foreach (var type in issued.Distinct().Where(type => !Effects.ContainsKey(type)))
            yield return MissingHandler(type);
        if (services is not null)
            foreach (var effect in Effects.Values)
                if (effect.MissingService(services) is { } problem)
                    yield return problem;
    }

    internal virtual Type? OutcomeType => null;

    internal StepEngine? StepWorkflow { get; init; }

    internal virtual object ConvertSignalOutcome(object outcome, string argument) =>
        throw new InvalidOperationException($"Entity [{TypeName.Value}] cannot use {argument}: on a signal. " +
            $"Declare an outcome type and OnOutcome on EntityDefinition. Received [{outcome.GetType()}].");
    internal virtual MethodInfo? OutcomeMethod => null;

    internal virtual Decision<TCommand, TEvent> DecideOutcome(
        TState state, object outcome, DecisionContext<TState, TCommand, TEvent> context) =>
        throw new InvalidOperationException($"Entity [{TypeName.Value}] has no OnOutcome function.");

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

/// <summary>An entity with a separate protocol and decision function for effect outcomes.</summary>
public sealed record EntityDefinition<TState, [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TCommand, TEvent, [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TOutcome>
    : EntityDefinition<TState, TCommand, TEvent>
    where TOutcome : notnull
{
    /// <summary>Defines an entity and registers the effects that produce its outcomes.</summary>
    public EntityDefinition(
        EntityTypeName TypeName,
        Func<EntityId, TState> InitialState,
        Func<TState, TCommand, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> Decide,
        Func<TState, TOutcome, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> OnOutcome,
        Func<TState, TEvent, TState> Evolve,
        EntityOptions? Options = null,
        Func<EffectBuilder<TState, TOutcome>, EffectBuilder<TState, TOutcome>>? effects = null)
        : base(TypeName, InitialState, Decide, Evolve, Options)
    {
        this.OnOutcome = OnOutcome;
        if (effects is not null)
            Effects = effects(new EffectBuilder<TState, TOutcome>(TypeName)).Effects;
    }

    /// <summary>Decides the events and effects for an effect answer or give-up.</summary>
    public Func<TState, TOutcome, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> OnOutcome { get; init; }

    public void Deconstruct(
        out EntityTypeName TypeName,
        out Func<EntityId, TState> InitialState,
        out Func<TState, TCommand, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> Decide,
        out Func<TState, TOutcome, DecisionContext<TState, TCommand, TEvent>, Decision<TCommand, TEvent>> OnOutcome,
        out Func<TState, TEvent, TState> Evolve,
        out EntityOptions? Options)
    {
        Deconstruct(out TypeName, out InitialState, out Decide, out Evolve, out Options);
        OnOutcome = this.OnOutcome;
    }

    internal override Type OutcomeType => typeof(TOutcome);

    internal override object ConvertSignalOutcome(object outcome, string argument)
    {
        try
        {
            return ReplyCommand<TOutcome>.ConvertCase(outcome, "outcome type") is { } result and not IUnion { Value: null }
                ? result
                : throw new InvalidOperationException("The outcome was uninitialized.");
        }
        catch (InvalidOperationException error)
        {
            throw new InvalidOperationException($"Entity [{TypeName.Value}] signal {argument}: requires a case of outcome type " +
                $"[{typeof(TOutcome)}]. Received [{outcome.GetType()}].", error);
        }
    }
    internal override MethodInfo OutcomeMethod => OnOutcome?.Method ??
        throw new InvalidOperationException($"Entity [{TypeName.Value}] requires an OnOutcome function.");

    internal override Decision<TCommand, TEvent> DecideOutcome(
        TState state, object outcome, DecisionContext<TState, TCommand, TEvent> context)
    {
        var decision = OnOutcome(state, (TOutcome)outcome, context);
        if (decision is NotHandled || decision.Value is null)
        {
            var type = (outcome is IUnion { Value: { } value } ? value : outcome).GetType();
            throw new InvalidOperationException($"Entity [{TypeName.Value}] OnOutcome did not handle {type.Name}. " +
                "Handle this outcome or return ctx.Ignore() to acknowledge it.");
        }
        return decision;
    }

    /// <inheritdoc cref="EntityDefinition{TState,TCommand,TEvent}.Accepts{TMessage}"/>
    public new EntityDefinition<TState, TCommand, TEvent, TOutcome> Accepts<TMessage>(Func<TMessage, TCommand> wrap)
        where TMessage : notnull =>
        (EntityDefinition<TState, TCommand, TEvent, TOutcome>)base.Accepts(wrap);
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
