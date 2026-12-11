using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using Akka.Actor;
using Akka.Cluster.Sharding;

namespace Akka.Durable;

internal sealed record WorkTargetRoute(IActorRef Actor, Type Protocol, Type? Input = null, Type? Outcome = null,
    Action? ValidateStart = null, HeaderPropagation? Headers = null, bool IsTemporary = false,
    StepEngine? Step = null, Func<object, object>? PackOutcome = null)
{
    private static readonly ConditionalWeakTable<ActorSystem, ConcurrentDictionary<(bool Workflow, string Type), WorkTargetRoute>>
        Routes = new();

    public static void Register(ActorSystem system, bool workflow, string name, WorkTargetRoute route)
    {
        if (!Routes.GetOrCreateValue(system).TryAdd((workflow, name), route))
            throw new InvalidOperationException($"The durable work target '{name}' is hosted twice.");
    }

    public static WorkTargetRoute Get(ActorSystem system, bool workflow, string name)
    {
        if (Routes.GetOrCreateValue(system).TryGetValue((workflow, name), out var route))
            return route;
        var registration = workflow ? "WithStepWorkflow or WithDurableWorkflow" : "WithDurableEntity";
        throw new InvalidOperationException($"Durable work target '{name}' is missing. Host it using {registration}.");
    }

    public Task<object> Ask(string id, object command, ImmutableDictionary<string, string>? headers,
        CancellationToken cancellationToken) =>
        Actor.Ask<object>(new ShardingEnvelope(id, headers is null ? command : new Carried(command, headers)),
            cancellationToken);
}
