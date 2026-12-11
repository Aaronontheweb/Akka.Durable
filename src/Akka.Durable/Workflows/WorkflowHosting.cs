using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using Akka.Actor;
using Akka.Cluster.Hosting;
using Akka.Cluster.Sharding;
using Akka.Event;
using Akka.Hosting;
using Akka.Reminders;
using Microsoft.Extensions.DependencyInjection;

namespace Akka.Durable;

internal delegate AkkaConfigurationBuilder HostWorkflowShard(AkkaConfigurationBuilder builder, EntityTypeName name,
    Func<string, IServiceProvider, Props> props, int numberOfShards, ShardOptions options,
    Action<ActorSystem, IActorRef, IServiceProvider> register);

/// <summary>Hosts durable workflow runs with Akka.Persistence.</summary>
public static class WorkflowHosting
{
    private static readonly ConditionalWeakTable<AkkaConfigurationBuilder, HashSet<string>> Names = new();

    [Obsolete("Durable await is removed in 0.2.0-beta.1. Use step workflows.")]
    public static AkkaConfigurationBuilder WithDurableWorkflow<TInput, TSignal, TOutcome>(
        this AkkaConfigurationBuilder builder, WorkflowType<TInput, TSignal, TOutcome> workflow,
        ShardedHosting? sharding = null, EntityOptions? options = null)
        where TInput : notnull where TSignal : notnull where TOutcome : notnull =>
        Host(builder, workflow, sharding, options, static signal => typeof(IUnion).IsAssignableFrom(signal));

    /// <summary>Preserves methods on a container of durable-await workflow pins when trimming.</summary>
    [Obsolete("Durable await is removed in 0.2.0-beta.1. Use step workflows.")]
    public static AkkaConfigurationBuilder WithDurableMethodContainer(this AkkaConfigurationBuilder builder,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods |
                                    DynamicallyAccessedMemberTypes.NonPublicMethods)] Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        DurableEntityHostingExtensions.SurfaceSourcesFor(builder).Containers.Add(type);
        return builder;
    }

    internal static AkkaConfigurationBuilder Host<TInput, TSignal, TOutcome>(
        AkkaConfigurationBuilder builder, WorkflowType<TInput, TSignal, TOutcome> workflow,
        ShardedHosting? sharding, EntityOptions? options, Func<Type, bool> isSignalUnion,
        Func<Type, bool>? requiresCallPayloadBinding = null)
        where TInput : notnull where TSignal : notnull where TOutcome : notnull
    {
        ArgumentNullException.ThrowIfNull(workflow);
        var name = new EntityTypeName(workflow.Name.Value);
        var settings = options ?? EntityOptions.Default;
        if (settings.WorkTimeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(options), settings.WorkTimeout,
                $"Workflow [{name.Value}] requires a positive work timeout.");
        if (sharding is not null) ArgumentOutOfRangeException.ThrowIfNegativeOrZero(settings.NumberOfShards);
        ClaimName(builder, name.Value);
        var sources = DurableEntityHostingExtensions.SurfaceSourcesFor(builder);
        if (sources.Workflows.Count == 0)
            builder.WithActors((_, _, resolver) => WorkflowMethodPins.Validate(
                sources.Workflows.Values.Select(entry => entry.Implementation), sources.Containers,
                resolver.GetService<IServiceProvider>().GetService<IServiceProviderIsService>()));
        sources.Workflows.Add(name.Value, (workflow.ImplementationType, workflow.HasExplicitName));
        DurableEntityHostingExtensions.AddFrameworkSerializerOnce(builder);
        ReminderMessageTypes.Register<RunWake>();

        builder.WithActors((system, _) =>
        {
            if (!isSignalUnion(typeof(TSignal)))
                throw new InvalidOperationException($"Workflow [{name.Value}] needs a closed signal union. " +
                    $"[{typeof(TSignal)}] is not a supported union for this host.");
            var types = new[] { typeof(TInput), typeof(TSignal), typeof(TOutcome) };
            DurableEntityHostingExtensions.EnsureSerializable(system, "Workflow", name,
                types.Where(type => !WorkValues.IsScalar(type)).ToArray());
        });

        Props ForId(string id, IServiceProvider services) =>
            Props.Create(() => new WorkflowRunActor<TInput, TSignal, TOutcome>(new WorkflowId(id), workflow, settings, services,
                requiresCallPayloadBinding));

        void Register(ActorSystem system, IActorRef region, IServiceProvider services) =>
            WorkTargetRoute.Register(system, workflow: true, name.Value,
                new WorkTargetRoute(region, typeof(TSignal), typeof(TInput), typeof(TOutcome),
                    () => ValidateDependencies(workflow, services, system.Log), services.GetService<HeaderPropagation>()));

        if (sharding is not null)
        {
            return workflow.Shard(builder, name, ForId, settings.NumberOfShards,
                DurableEntityHostingExtensions.ToShardOptions(sharding, settings, StopEntity.Instance), Register);
        }

        return builder.WithActors((system, _, resolver) =>
        {
            var services = resolver.GetService<IServiceProvider>();
            Func<string, Props> props = id => ForId(id, services);
            var host = system.ActorOf(Props.Create(() => new LocalEntityHost(
                props, StopEntity.Instance, settings.PassivateIdleAfter)), LocalEntityHost.ActorName(name));
            Register(system, host, services);
        });
    }

    internal static void ClaimName(AkkaConfigurationBuilder builder, string name)
    {
        if (!Names.GetOrCreateValue(builder).Add(name))
            throw new InvalidOperationException($"Workflow [{name}] is registered twice. Choose a unique workflow name.");
    }

    private static void ValidateDependencies<TInput, TSignal, TOutcome>(
        WorkflowType<TInput, TSignal, TOutcome> workflow, IServiceProvider services, ILoggingAdapter log)
        where TInput : notnull where TSignal : notnull where TOutcome : notnull
    {
        var scope = services.CreateAsyncScope();
        WorkflowBase<TInput, TSignal, TOutcome>? instance = null;
        try
        {
            instance = workflow.Activate(scope.ServiceProvider);
        }
        finally
        {
            _ = DisposeScope(scope, instance, log);
        }
    }

    internal static async Task DisposeScope(AsyncServiceScope scope, object? workflow, ILoggingAdapter log)
    {
        try
        {
            // The activation factory owns the workflow instance. Its dependencies belong to the scope.
            await using var dependencies = scope.ConfigureAwait(false);
            if (workflow is IAsyncDisposable asyncDisposable) await asyncDisposable.DisposeAsync().ConfigureAwait(false);
            else if (workflow is IDisposable disposable) disposable.Dispose();
        }
        catch (Exception error)
        {
            log.Error(error, "Failed to dispose workflow dependencies");
        }
    }

    internal static AkkaConfigurationBuilder Shard<TWorkflow>(AkkaConfigurationBuilder builder, EntityTypeName name,
        Func<string, IServiceProvider, Props> props, int numberOfShards, ShardOptions options,
        Action<ActorSystem, IActorRef, IServiceProvider> register)
    {
        builder.WithShardRegion<WorkflowRunRegion<TWorkflow>>(name.Value,
            (_, _, resolver) => id => props(id, resolver.GetService<IServiceProvider>()),
            HashCodeMessageExtractor.Create(numberOfShards, _ => null), options);
        return builder.WithActors(async (system, registry, resolver) =>
            register(system, await registry.GetAsync<WorkflowRunRegion<TWorkflow>>(), resolver.GetService<IServiceProvider>()));
    }

    private sealed class WorkflowRunRegion<TWorkflow>;
}
