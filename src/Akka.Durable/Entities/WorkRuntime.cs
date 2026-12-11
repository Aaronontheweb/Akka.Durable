using System.Collections.Immutable;

namespace Akka.Durable;

internal static class WorkRuntime
{
    internal static IStoredWork Store(WorkItem item, DateTimeOffset now, ImmutableDictionary<string, string>? headers)
    {
        var options = new StoredWorkOptions(now, item.Description, headers);
        return item.Request switch
        {
            EffectRequest request => new StoredEffect(request.Effect, options),
            AskRequest request => new StoredAsk(request.Type.Value, request.Id.Value, request.Command,
                options, item.Policy.First, item.Policy.Max),
            SignalRequest request => new StoredSignal(WorkflowAddress(request.Type, request.HasExplicitName),
                request.Id.Value, request.Signal, options, request.WhenNotStarted)
            {
                Delivered = WorkValues.Encode(request.Delivered),
                NotDelivered = WorkValues.Encode(request.NotDelivered),
            },
            StartRequest request => new StoredStart(WorkflowAddress(request.Type, request.HasExplicitName), request.Id.Value, request.Input, options),
            _ => throw new InvalidOperationException("Unknown durable work request."),
        };
    }

    private static string WorkflowAddress(WorkflowTypeName type, bool hasExplicitName) => hasExplicitName
        ? type.Value
        : throw new InvalidOperationException($"Entity work needs a stable address for workflow '{type.Value}'. Pass an explicit name to Define.");
}
