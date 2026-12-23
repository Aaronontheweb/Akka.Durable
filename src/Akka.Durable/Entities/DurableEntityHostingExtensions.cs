using System.Diagnostics.CodeAnalysis;
using Akka.Actor;
using Akka.Cluster.Hosting;
using Akka.Cluster.Sharding;
using Akka.DependencyInjection;
using System.Runtime.CompilerServices;
using System.Runtime.Serialization;
using Akka.Hosting;
using Akka.Reminders;
using Akka.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Akka.Durable;

/// <summary>
/// <see cref="ActorRegistry"/> key for the shard region or local host of the entity type whose
/// command protocol is <typeparamref name="TCommand"/>.
/// </summary>
/// <remarks>
/// The registry is keyed by command type, so each entity type must have its own command type
/// (typically an entity-specific command union). <c>WithDurableEntity</c> rejects a second entity type
/// with the same command type.
/// </remarks>
public sealed class EntityRegion<TCommand>
{
    private EntityRegion() { }
}

/// <summary>
/// <see cref="ActorRegistry"/> key used by state-aware refs (<see cref="IDurableEntityRefs{TCommand,TState,TEvent}"/>).
/// It points at the same shard region or local host as <see cref="EntityRegion{TCommand}"/>.
/// </summary>
/// <remarks>
/// A <typeparamref name="TState"/> or <typeparamref name="TEvent"/> that doesn't match the registered entity
/// definition has no registry entry, so resolving the ref fails with Akka.Hosting's
/// <see cref="MissingActorRegistryEntryException"/>.
/// </remarks>
public sealed class EntityRegion<TCommand, TState, TEvent>
{
    private EntityRegion() { }
}

public static class DurableEntityHostingExtensions
{
    /// <summary>
    /// Registers <see cref="IEntityRefs{TCommand}"/> and <see cref="IDurableEntityRefs{TCommand,TState,TEvent}"/>
    /// for injection. Call once alongside <c>WithDurableEntity</c>.
    /// </summary>
    public static IServiceCollection AddDurableEntities(this IServiceCollection services)
    {
        services.TryAddSingleton(typeof(IEntityRefs<>), typeof(EntityRefs<>));
        services.TryAddSingleton(typeof(IDurableEntityRefs<,,>), typeof(DurableEntityRefs<,,>));
        HeaderPropagation.Register(services);
        return services;
    }

    /// <summary>
    /// Registers the <c>akka-durable-entity-recovery</c> health check for this process.
    /// The check reports unhealthy while any durable entity is waiting to retry recovery.
    /// </summary>
    public static IServiceCollection AddDurableEntityRecoveryHealthCheck(this IServiceCollection services)
    {
        services.AddHealthChecks().AddCheck("akka-durable-entity-recovery", new EntityRecoveryHealthCheck());
        return services;
    }

    /// <summary>
    /// Hosts a durable entity type: in a shard region when <paramref name="sharding"/> is given,
    /// otherwise in a local host actor in this process.
    /// </summary>
    public static AkkaConfigurationBuilder WithDurableEntity<TState, [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TCommand, TEvent>(
        this AkkaConfigurationBuilder builder,
        EntityDefinition<TState, TCommand, TEvent> definition,
        ShardedHosting? sharding = null) =>
        builder.WithDurableEntity(definition, requireExplicitNames: true, sharding);

    /// <summary>Hosts a durable entity type with an optional check for explicit effect manifests.</summary>
    /// <param name="builder">The application actor system configuration.</param>
    /// <param name="definition">The entity to host.</param>
    /// <param name="requireExplicitNames">Requires a manifest on each effect record at startup. Defaults to true.</param>
    /// <param name="sharding">The sharded hosting settings, if any.</param>
    public static AkkaConfigurationBuilder WithDurableEntity<TState, [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TCommand, TEvent>(
        this AkkaConfigurationBuilder builder,
        EntityDefinition<TState, TCommand, TEvent> definition,
        bool requireExplicitNames,
        ShardedHosting? sharding = null)
    {
        EnsureOwnCommandType(builder, definition.TypeName, typeof(TCommand));
        var sources = SurfaceSourcesFor(builder);
        if (sources.Entities.Count == 0)
            builder.WithActors((_, _, resolver) =>
            {
                ReplyCommand.Validate(sources.Entities.Values.Select(entity => entity.CheckReplyCases()));
                foreach (var entity in sources.Entities.Values)
                    entity.ValidateEffects();
                var services = resolver.GetService<IServiceProvider>();
                CheckEffectRegistrations(sources.Entities.Select(entry =>
                    (entry.Key, entry.Value.CheckRegistrations(services))));
            });

        sources.Entities.Add(definition.TypeName.Value, new(() => definition.ValidateEffects(requireExplicitNames),
            definition.FindRegistrationProblems, ReplyCommand<TCommand>.FindProblems, definition.OutcomeType,
            definition.Effects.Values
                .Select(effect => new EffectSurface(effect.Inspect(), effect.Answer is not null)).ToArray()));

        return builder.HostEntity<TState, TCommand, TEvent, EntityRegion<TCommand>>(definition, sharding,
            (system, registry, resolver, region) =>
            {
                registry.Register<EntityRegion<TCommand, TState, TEvent>>(region);
                // Keep the header propagation with the route, so Definition.Ref carries headers like an injected ref.
                var headers = resolver.GetService<IServiceProvider>().GetService<HeaderPropagation>();
                WorkTargetRoute.Register(system, workflow: false, definition.TypeName.Value,
                    new(region, typeof(TCommand), Headers: headers));
            });
    }

    internal sealed record EffectSurface(RegisteredEffect Effect, bool HasAnswer);
    internal sealed record EntitySurface(Action ValidateEffects, Func<IServiceProvider?, IEnumerable<string>> CheckRegistrations,
        Func<IReadOnlyList<string>> CheckReplyCases, Type? OutcomeType, EffectSurface[] Effects);

    internal static void CheckEffectRegistrations(IEnumerable<(string Entity, IEnumerable<string> Problems)> entities)
    {
        var groups = entities.OrderBy(entry => entry.Entity, StringComparer.Ordinal)
            .Select(entry => (entry.Entity, Problems: entry.Problems.Order(StringComparer.Ordinal).ToArray()))
            .Where(entry => entry.Problems.Length > 0)
            .Select(entry => $"[{entry.Entity}]{Environment.NewLine}  {string.Join(Environment.NewLine + "  ", entry.Problems)}")
            .ToArray();
        if (groups.Length > 0)
            throw new InvalidOperationException("Durable entity effect registration failed." + Environment.NewLine +
                string.Join(Environment.NewLine, groups));
    }

    internal sealed class SurfaceSources
    {
        public Dictionary<string, EntitySurface> Entities { get; } = new(StringComparer.Ordinal);
        public Dictionary<string, (StepEngine Engine, Func<Type, string?> Manifest)> StepWorkflows { get; } = new(StringComparer.Ordinal);
    }

    private static readonly ConditionalWeakTable<AkkaConfigurationBuilder, SurfaceSources> Sources = new();

    internal static SurfaceSources? GetSurfaceSources(AkkaConfigurationBuilder builder) =>
        Sources.TryGetValue(builder, out var sources) ? sources : null;

    internal static SurfaceSources SurfaceSourcesFor(AkkaConfigurationBuilder builder) => Sources.GetOrCreateValue(builder);

    /// <summary>
    /// Runs Akka.Reminders in this process with a resolver that can deliver to durable entities in either hosting mode.
    /// Configure storage and reminder settings in <paramref name="configure"/>.
    /// </summary>
    public static AkkaConfigurationBuilder WithDurableEntityReminders(this AkkaConfigurationBuilder builder,
        Action<LocalReminderConfigurationBuilder>? configure = null) =>
        builder.WithLocalReminders(reminders =>
        {
            reminders.WithResolver(system => new DurableEntityReminderResolver(system));
            configure?.Invoke(reminders);
        });

    /// <summary>
    /// Hosts an entity type and registers its shard region or local host in the <see cref="ActorRegistry"/>
    /// under <typeparamref name="TRegion"/>. Refs find the entity type by that key.
    /// Use <paramref name="alsoRegister"/> to register the same actor under more keys.
    /// </summary>
    internal static AkkaConfigurationBuilder HostEntity<TState, [DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TCommand, TEvent, TRegion>(
        this AkkaConfigurationBuilder builder,
        EntityDefinition<TState, TCommand, TEvent> definition,
        ShardedHosting? sharding,
        Action<ActorSystem, IActorRegistry, IDependencyResolver, IActorRef>? alsoRegister = null)
    {
        Func<string, Props> EntityProps(ActorSystem system, IDependencyResolver resolver)
        {
            var services = resolver.GetService<IServiceProvider>();
            ITimeProvider time = definition.StepWorkflow is null ? system.Scheduler :
                services.GetService<ITimeProvider>() ?? system.Scheduler;
            return entityId =>
            {
                var id = new EntityId(entityId);
                var recovery = new EntityActivation.RecoveryState();
                var entity = Props.Create<EntityActor<TState, TCommand, TEvent>>(id, definition, services, time, recovery);
                return Props.Create(() => new EntityActivation(entity, id, definition.TypeName, recovery));
            };
        }

        var options = definition.Options ?? EntityOptions.Default;
        Positive(nameof(EntityOptions.WorkTimeout), options.WorkTimeout);
        Positive(nameof(EntityOptions.FirstWorkAlertAfter), options.FirstWorkAlertAfter);
        Positive(nameof(EntityOptions.WorkAlertInterval), options.WorkAlertInterval);

        void Positive(string option, TimeSpan value)
        {
            if (value <= TimeSpan.Zero)
                throw new ArgumentOutOfRangeException(nameof(definition), value,
                    $"EntityOptions.{option} for [{definition.TypeName.Value}] must be positive.");
        }

        var stopMessage = StopEntity.Instance;
        var passivateIdleAfter = options.PassivateIdleAfter;

        AddFrameworkSerializerOnce(builder);

        // Fail at startup, before any entity runs, if an entity type would fall back to the
        // System.Object serializer: events, snapshots, reminders and remote commands all serialize.
        builder.WithActors((system, _) =>
        {
            if (definition.StepWorkflow is null)
                EnsureSerializable(system, "Durable entity", definition.TypeName, typeof(TState), typeof(TCommand), typeof(TEvent));
            foreach (var effect in definition.Effects.Values)
                EnsureSerializable(system, "Durable entity effect", definition.TypeName, effect.EffectType);
            EntityMetrics.Initialize();
        });

        ReminderMessageTypes.Register<WorkWake>();

        if (sharding is not null)
        {
            if (options.NumberOfShards <= 0)
                throw new ArgumentOutOfRangeException(nameof(definition), options.NumberOfShards,
                    $"EntityOptions.NumberOfShards for [{definition.TypeName.Value}] must be positive.");

            // Entity refs and reminders send ShardingEnvelopes, which sharding routes on its own.
            builder.WithShardRegion<TRegion>(
                definition.TypeName.Value,
                (system, _, resolver) => EntityProps(system, resolver),
                HashCodeMessageExtractor.Create(options.NumberOfShards, _ => null),
                ToShardOptions(sharding, options, stopMessage));

            return alsoRegister is null
                ? builder
                : builder.WithActors(async (system, registry, resolver) =>
                    alsoRegister(system, registry, resolver, await registry.GetAsync<TRegion>()));
        }

        return builder.WithActors((system, registry, resolver) =>
        {
            var entityProps = EntityProps(system, resolver);
            var host = system.ActorOf(
                Props.Create(() => new LocalEntityHost(entityProps, stopMessage, passivateIdleAfter)),
                LocalEntityHost.ActorName(definition.TypeName));
            registry.Register<TRegion>(host);
            alsoRegister?.Invoke(system, registry, resolver, host);
        });
    }

    /// <summary>
    /// The sharding settings for one entity type. The application chooses where the entities run and how
    /// sharding stores its state. The stop message and idle passivation are always the library's.
    /// </summary>
    internal static ShardOptions ToShardOptions(ShardedHosting sharding, EntityOptions options, object stopMessage) =>
        new()
        {
            Role = sharding.Role,
            StateStoreMode = sharding.StateStoreMode,
            RememberEntities = sharding.RememberEntities,
            RememberEntitiesStore = sharding.RememberEntitiesStore,

            // Hand-off uses the same stop message as passivation, so persistent entities stop cleanly.
            HandOffStopMessage = stopMessage,

            // Zero is the value sharding reads as off, so a timeout that is not positive maps to it.
            PassivateIdleEntityAfter =
                options.PassivateIdleAfter > TimeSpan.Zero ? options.PassivateIdleAfter : TimeSpan.Zero,
        };

    private static readonly ConditionalWeakTable<AkkaConfigurationBuilder, Dictionary<Type, EntityTypeName>> RegionKeyOwners = [];

    /// <summary>
    /// Claims an <see cref="ActorRegistry"/> key for an entity type. Returns <c>null</c> when the key was
    /// free, or the entity type that already holds it.
    /// </summary>
    internal static EntityTypeName? ClaimRegionKey(AkkaConfigurationBuilder builder, EntityTypeName typeName, Type key)
    {
        var owners = RegionKeyOwners.GetOrCreateValue(builder);
        return owners.TryAdd(key, typeName) ? null : owners[key];
    }

    /// <summary>
    /// Entity refs and <c>Send</c> find an entity type by its command type, so one actor system cannot host
    /// two entity types with the same one. Without this check the second registration fails later, in the
    /// ActorRegistry, with an error that names neither entity type.
    /// </summary>
    private static void EnsureOwnCommandType(AkkaConfigurationBuilder builder, EntityTypeName typeName, Type commandType)
    {
        if (ClaimRegionKey(builder, typeName, commandType) is not { } owner) return;

        throw new InvalidOperationException(owner == typeName
            ? $"Durable entity [{typeName.Value}] is registered twice. Call WithDurableEntity once for each entity type."
            : $"Durable entities [{owner.Value}] and [{typeName.Value}] both use the command type {commandType.FullName}. " +
              "Each entity type needs its own command type, because entity refs and Send find the entity type by it.");
    }

    private static readonly ConditionalWeakTable<AkkaConfigurationBuilder, object> FrameworkSerializerAdded = [];

    /// <summary>Registers Akka.Durable's own serializer once per builder, however many entity types it hosts.</summary>
    internal static void AddFrameworkSerializerOnce(AkkaConfigurationBuilder builder)
    {
        if (FrameworkSerializerAdded.TryAdd(builder, FrameworkSerializerAdded))
            builder.WithCustomSerializer(DurableEntitySerializer.CreateSerializerDetails);
    }

    internal static void EnsureSerializable(ActorSystem system, string what, EntityTypeName typeName, params Type[] types)
    {
        var serialization = system.Serialization;
        var fallback = TryFindSerializer(serialization, typeof(object));

        var unbound = types
            .Where(type => TryFindSerializer(serialization, type) is not { } serializer
                           || (fallback is not null && serializer.Identifier == fallback.Identifier))
            .Select(type => type.FullName)
            .ToList();

        if (unbound.Count == 0) return;

        throw new InvalidOperationException(
            $"{what} [{typeName.Value}] cannot start: no serializer is registered for " +
            $"{string.Join(", ", unbound)}, so they would fall back to " +
            $"{fallback?.GetType().Name ?? "no serializer at all"}. Mark them [AkkaSerializable(Manifest = \"...\")] " +
            "(for a C# 15 union, the union itself as well as each case) under an [AkkaSerializer<TProtocol>] " +
            "serializer, and register it with WithCustomSerializer(YourSerializer.CreateSerializerDetails).");
    }

    /// <summary>True when <paramref name="type"/> has a serializer of its own, not the <see cref="object"/> fallback.</summary>
    internal static bool HasOwnSerializer(Akka.Serialization.Serialization serialization, Type type) =>
        TryFindSerializer(serialization, type) is { } found
        && (TryFindSerializer(serialization, typeof(object)) is not { } fallback || found.Identifier != fallback.Identifier);

    private static Serializer? TryFindSerializer(Akka.Serialization.Serialization serialization, Type type)
    {
        try
        {
            return serialization.FindSerializerForType(type);
        }
        catch (SerializationException)
        {
            // No binding and no System.Object fallback configured.
            return null;
        }
    }
}

internal sealed class EntityRefs<[DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TCommand>(IRequiredActor<EntityRegion<TCommand>> region, HeaderPropagation headers)
    : IEntityRefs<TCommand>
{
    public IEntityRef<TCommand> Get(EntityId id) => new EntityRef<TCommand>(id, region.ActorRef, headers);
}

internal sealed class DurableEntityRefs<[DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TCommand, TState, TEvent>(
    IRequiredActor<EntityRegion<TCommand, TState, TEvent>> region, ActorSystem system, HeaderPropagation headers)
    : IDurableEntityRefs<TCommand, TState, TEvent>
{
    public IDurableEntityRef<TCommand, TState, TEvent> Get(EntityId id) =>
        new EntityRef<TCommand, TState, TEvent>(id, region.ActorRef, system, headers);
}
