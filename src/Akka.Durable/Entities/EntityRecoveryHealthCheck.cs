using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Akka.Durable;

internal sealed class EntityRecoveryHealthCheck : IHealthCheck
{
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var backoffs = EntityMetrics.ReadRecoveryBackoffs();
        if (backoffs.Count == 0)
            return Task.FromResult(HealthCheckResult.Healthy());

        var entities = backoffs.Select(backoff => (IReadOnlyDictionary<string, string>)new Dictionary<string, string>
        {
            ["entityType"] = backoff.EntityType,
            ["entityId"] = backoff.EntityId,
            ["error"] = backoff.Error,
        }).ToArray();
        return Task.FromResult(HealthCheckResult.Unhealthy("Durable entities are waiting to retry recovery.",
            data: new Dictionary<string, object> { ["entities"] = entities }));
    }
}
