using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Akka.Actor;
using Microsoft.Extensions.DependencyInjection;

namespace Akka.Durable;

internal static class HostedWorkflowTargets
{
    private sealed record Target(WorkflowTypeName Name, (Type Checkpoint, Type Signal)? AwaitContract);

    private static readonly ConditionalWeakTable<ActorSystem, ConcurrentDictionary<Type, Target>> Targets = new();

    internal static void Register(ActorSystem system, Type key, WorkflowTypeName name,
        (Type Checkpoint, Type Signal)? awaitContract = null)
    {
        var target = new Target(name, awaitContract);
        // Await hosting also registers the underlying workflow. Preserve the domain contract in either order.
        Targets.GetOrCreateValue(system).AddOrUpdate(key, target,
            (_, registered) => awaitContract is null && registered.Name == name ? registered : target);
    }

    internal static IWorkflowRef<TInput, TState, TFact, TOutcome> Get<TInput, TState, TFact, TOutcome>(
        IServiceProvider services, WorkflowTypeName workflow, WorkflowId id,
        (Type Checkpoint, Type Signal)? awaitContract = null)
        where TState : notnull
    {
        var system = services.GetRequiredService<ActorSystem>();
        var key = typeof(WorkflowRegion<TInput, TState, TFact, TOutcome>);
        if (!Targets.TryGetValue(system, out var hosted) || !hosted.TryGetValue(key, out var target))
            throw new InvalidOperationException(
                $"Workflow [{workflow.Value}] is not hosted in this actor system. Host it with WithDurableWorkflow.");

        // A typed ref alone would resolve a different workflow registered under the same four types.
        if (workflow != target.Name)
            throw new InvalidOperationException(
                $"Workflow [{workflow.Value}] was requested, but [{target.Name.Value}] is hosted with those types. " +
                "Pass the same definition to WithDurableWorkflow and to the caller.");

        if (awaitContract is { } requested)
        {
            if (target.AwaitContract is not { } registered)
                throw new InvalidOperationException(
                    $"Workflow [{workflow.Value}] has no hosted await contract. Pass the await workflow to WithDurableWorkflow.");

            if (requested != registered)
                throw new InvalidOperationException(
                    $"Workflow [{workflow.Value}] is hosted with checkpoint type {registered.Checkpoint.FullName} and " +
                    $"signal type {registered.Signal.FullName}. The requested definition uses checkpoint type " +
                    $"{requested.Checkpoint.FullName} and signal type {requested.Signal.FullName}. " +
                    "Use a definition with the hosted checkpoint and signal types.");
        }

        return services.GetRequiredService<IWorkflowRefs<TInput, TState, TFact, TOutcome>>().Get(id);
    }
}
