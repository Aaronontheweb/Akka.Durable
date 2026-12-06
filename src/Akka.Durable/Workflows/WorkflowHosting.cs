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

    public static AkkaConfigurationBuilder WithDurableWorkflow<TInput, TSignal, TOutcome>(
        this AkkaConfigurationBuilder builder, WorkflowType<TInput, TSignal, TOutcome> workflow,
        ShardedHosting? sharding = null, EntityOptions? options = null)
        where TInput : notnull where TSignal : IUnion where TOutcome : notnull
    {
        ArgumentNullException.ThrowIfNull(workflow);
        var name = new EntityTypeName(workflow.Name.Value);
        var settings = options ?? EntityOptions.Default;
        if (settings.WorkTimeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(options), settings.WorkTimeout,
                $"Workflow [{name.Value}] requires a positive work timeout.");
        if (sharding is not null) ArgumentOutOfRangeException.ThrowIfNegativeOrZero(settings.NumberOfShards);
        if (!Names.GetOrCreateValue(builder).Add(name.Value))
            throw new InvalidOperationException($"Workflow [{name.Value}] is registered twice. Choose a unique workflow name.");
        DurableEntityHostingExtensions.AddFrameworkSerializerOnce(builder);
        ReminderMessageTypes.Register<RunWake>();

        builder.WithActors((system, _) =>
        {
            var types = new[] { typeof(TInput), typeof(TSignal), typeof(TOutcome) };
            DurableEntityHostingExtensions.EnsureSerializable(system, "Workflow", name,
                types.Where(type => !WorkValues.IsScalar(type)).ToArray());
        });

        Props ForId(string id, IServiceProvider services) =>
            Props.Create(() => new WorkflowRunActor<TInput, TSignal, TOutcome>(new WorkflowId(id), workflow, settings, services));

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

    private static void ValidateDependencies<TInput, TSignal, TOutcome>(
        WorkflowType<TInput, TSignal, TOutcome> workflow, IServiceProvider services, ILoggingAdapter log)
        where TInput : notnull where TSignal : IUnion where TOutcome : notnull
    {
        var scope = services.CreateAsyncScope();
        Workflow<TInput, TSignal, TOutcome>? instance = null;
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
