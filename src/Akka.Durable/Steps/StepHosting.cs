using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Akka.Actor;
using Akka.Cluster.Sharding;
using Akka.Hosting;
using Akka.Reminders;
using Microsoft.Extensions.DependencyInjection;

namespace Akka.Durable.Steps;

public static class StepHosting
{
    private static readonly ConditionalWeakTable<ActorSystem, ConcurrentDictionary<string, IActorRef>> Routes = new();

    /// <summary>Host a step workflow on the entity runtime, locally or in Cluster Sharding.</summary>
    public static AkkaConfigurationBuilder WithStepFlow<TInput, TOutcome>(this AkkaConfigurationBuilder builder,
        StepFlow<TInput, TOutcome> flow, ShardedHosting? sharding = null, EntityOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(flow);
        var name = new EntityTypeName(flow.Name);
        var sources = DurableEntityHostingExtensions.ConfigureWorkMethods(builder);
        if (!sources.StepFlows.TryAdd(flow.Name, () => flow.Model.Surface))
            throw new InvalidOperationException($"Step flow '{flow.Name}' is hosted twice. Use a distinct name in Flow.Define.");

        // Build the step declarations at startup, before registering any route for this flow.
        DurableEntityHostingExtensions.AddFrameworkSerializerOnce(builder);
        builder.WithActors((system, _, resolver) =>
        {
            var services = resolver.GetService<IServiceProvider>();
            if (sources.EntityNames.Contains(flow.Name) || sources.Workflows.ContainsKey(flow.Name))
                throw new InvalidOperationException($"Step flow '{flow.Name}' shares a host name with another durable type. Use a distinct name in Flow.Define.");
            var model = flow.Model;
            foreach (var step in model.Surface)
            {
                if (step.Service is { } contract)
                    EntityActor<StepState, StepCommand, StepEvent>.EnsureWorkService(services,
                        WorkNames.Operation(contract, step.Operation!), contract);
                if (step.Answer is { IsAbstract: false, IsInterface: false } answer && answer != typeof(object))
                    EnsurePayloadSerializer(system, name, $"Answer of step '{step.Name}'", answer);
            }
            foreach (var type in model.PayloadTypes)
                EnsurePayloadSerializer(system, name, "Step flow", type);
        });

        var run = new StepRun(() => flow.Model);
        var entity = new EntityDefinition<StepState, StepCommand, StepEvent>(name, _ => StepState.Empty,
            run.Decide, StepRun.Evolve, options) { WorkHooks = run };
        ReminderMessageTypes.Register<WakeStepRun>();

        // Several flows use the same internal protocol, so register routes under their own names.
        return builder.HostEntity<StepState, StepCommand, StepEvent, StepRegion>(entity, sharding,
            (system, _, region) => Routes.GetOrCreateValue(system).TryAdd(flow.Name, region), registerRegionKey: false);
    }

    private static void EnsurePayloadSerializer(ActorSystem system, EntityTypeName name, string what, Type type)
    {
        type = Nullable.GetUnderlyingType(type) ?? type;
        if (!WorkValues.IsScalar(type))
            DurableEntityHostingExtensions.EnsureSerializable(system, what, name, type);
    }

    internal static IActorRef Route(ActorSystem system, string name) =>
        Routes.GetOrCreateValue(system).TryGetValue(name, out var region) ? region :
            throw new InvalidOperationException($"Step flow '{name}' is missing. Host it with WithStepFlow.");

    private sealed class StepRegion;

}

public enum StepSignalStatus { Accepted, Duplicate, NotStarted, Finished }

public sealed record StepRunStatus<TOutcome>(bool Started, string? Step, Guid? EntryId, DateTimeOffset? EnteredAt, bool Finished,
    TOutcome? Outcome);

public sealed class StepRunRef<TInput, TOutcome>
{
    private readonly IActorRef _region;
    private readonly ActorSystem _system;

    internal StepRunRef(WorkflowId id, ActorSystem system, IActorRef region) => (Id, _system, _region) = (id, system, region);

    public WorkflowId Id { get; }

    /// <summary>Start once. Later starts return the current status, including a finished run's outcome.</summary>
    public async Task<StepRunStatus<TOutcome>> StartAsync(TInput input, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(input);
        return Read(await Ask<StepStatusReply>(new StartStepRun(WorkValues.Encode(input)!), cancellationToken));
    }

    public async Task<StepSignalStatus> SignalAsync<TSignal>(string signalId, TSignal signal, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(signalId);
        ArgumentNullException.ThrowIfNull(signal);
        var payload = signal is IUnion union ? union.Value ?? throw new ArgumentException("Supply an initialized signal.", nameof(signal)) : signal;
        var reply = await Ask<StepSignalReply>(new SignalStepRun(signalId, WorkValues.Encode(payload)!), cancellationToken);
        return (StepSignalStatus)reply.Status;
    }

    public async Task<StepRunStatus<TOutcome>> GetStatusAsync(CancellationToken cancellationToken = default)
    {
        var reply = await Ask<EntityStateReply>(GetEntityState.Instance, cancellationToken);
        return Read(((StepState)reply.State).Status);
    }

    public async Task<StepRunStatus<TOutcome>> WaitForStatusAsync(Func<StepRunStatus<TOutcome>, bool> until,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(until);
        var snapshot = await StateSubscription.WaitAsync(_system, _region, new EntityId(Id.Value),
            reply => new StateSnapshot<StepRunStatus<TOutcome>>(Read(((StepState)reply.State).Status), reply.SequenceNr),
            until, cancellationToken);
        return snapshot.State;
    }

    private Task<T> Ask<T>(object message, CancellationToken cancellationToken) =>
        _region.Ask<T>(new ShardingEnvelope(Id.Value, message), cancellationToken);

    private static StepRunStatus<TOutcome> Read(StepStatusReply reply) =>
        new(reply.Started, reply.Step, reply.Entry, reply.EnteredAt, reply.Outcome is not null,
            reply.Outcome is { } outcome ? (TOutcome?)WorkValues.Decode(outcome) : default);
}
