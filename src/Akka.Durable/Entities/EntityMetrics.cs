using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Akka.Actor;

namespace Akka.Durable;

internal sealed record RecoveryBackoff(string EntityType, string EntityId, string Error);

internal static class EntityMetrics
{
    private static readonly Meter Meter = new("Akka.Durable");
    private static readonly ConcurrentDictionary<IActorRef, RecoveryBackoff> InBackoff = new();

    private static readonly ObservableGauge<long> RecoveryBackoffGauge = Meter.CreateObservableGauge<long>(
        "akka.durable.entity.recovery.backoff", () => InBackoff.Count,
        description: "Entity activations waiting before retrying recovery.");

    private static readonly Counter<long> RecoveryFailures = Meter.CreateCounter<long>(
        "akka.durable.entity.recovery.failures", description: "Failed entity recovery attempts.");

    private static readonly Counter<long> WorkGiveUps = Meter.CreateCounter<long>(
        "akka.durable.entity.work.give_ups", description: "Work settled as gave up after exhausting its retry policy.");

    private static readonly Counter<long> WorkAttemptsFailed = Meter.CreateCounter<long>(
        "akka.durable.entity.work.attempts_failed", description: "Work attempts that failed or timed out.");

    internal static void Initialize() => _ = RecoveryBackoffGauge;

    internal static void EnterRecoveryBackoff(IActorRef activation, RecoveryBackoff backoff) => InBackoff[activation] = backoff;

    internal static void LeaveRecoveryBackoff(IActorRef activation) => InBackoff.TryRemove(activation, out _);

    internal static ICollection<RecoveryBackoff> ReadRecoveryBackoffs() => InBackoff.Values;

    internal static void RecoveryFailed(EntityTypeName type) => RecoveryFailures.Add(1,
        new KeyValuePair<string, object?>("entity.type", type.Value));

    internal static void WorkGaveUp(EntityTypeName type, string operation) => WorkGiveUps.Add(1,
        new KeyValuePair<string, object?>("entity.type", type.Value),
        new KeyValuePair<string, object?>("work.operation", operation));

    internal static void WorkAttemptFailed() => WorkAttemptsFailed.Add(1);
}
