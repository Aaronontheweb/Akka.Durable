using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using Akka.Actor;
using Akka.Cluster.Sharding;

namespace Akka.Durable;

internal sealed record WorkTargetRoute(IActorRef Actor, Type Protocol, Type? Input = null, Type? Outcome = null,
    HeaderPropagation? Headers = null,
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
        var registration = workflow ? "WithStepWorkflow" : "WithDurableEntity";
        throw new InvalidOperationException($"Durable work target '{name}' is missing. Host it using {registration}.");
    }

    /// <summary>
    /// Sends work to an entity or a workflow and waits for its reply. The token alone ends the wait: it carries
    /// <see cref="EntityOptions.WorkTimeout"/>. Akka's ask timeout does not apply, so it cannot end an attempt early
    /// with an error that does not say the outcome is unknown.
    /// </summary>
    public Task<object> Ask(string id, object command, ImmutableDictionary<string, string>? headers,
        CancellationToken cancellationToken) =>
        Actor.Ask<object>(new ShardingEnvelope(id, headers is null ? command : new Carried(command, headers)),
            System.Threading.Timeout.InfiniteTimeSpan, cancellationToken);
}
