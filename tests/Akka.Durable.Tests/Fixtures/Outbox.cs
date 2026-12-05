using System.Collections.Concurrent;
using System.Collections.Immutable;

namespace Akka.Durable.Tests.Fixtures;

using OutboxContext = DecisionContext<OutboxState, OutboxCommand, OutboxEvent>;
using OutboxWork = Work<OutboxState, OutboxCommand, OutboxEvent>;
using OutboxDecision = Decision<OutboxCommand, OutboxEvent>;

public sealed record OutboxState(ImmutableArray<string> Log);
public sealed record SendMail(string Name);
public readonly union OutboxCommand(SendMail);
public sealed record Logged(string Line);
public readonly union OutboxEvent(Logged);

public sealed class OutboxWorld
{
    public ConcurrentQueue<WorkDelivery> Deliveries { get; } = new();
    public Func<WorkDelivery, CancellationToken, Task> OnAttempt { get; set; } = (_, _) => Task.CompletedTask;
}

public sealed class MailService(OutboxWorld world)
{
    public async Task<int> Deliver(string name, WorkDelivery delivery, CancellationToken cancellationToken)
    {
        world.Deliveries.Enqueue(delivery);
        await world.OnAttempt(delivery, cancellationToken);
        return delivery.Attempt;
    }
}

public static class Outbox
{
    private static readonly BoundedRetry Policy = Retry.Every(TimeSpan.FromMilliseconds(100), attempts: 3);

    public static readonly EntityDefinition<OutboxState, OutboxCommand, OutboxEvent> Definition =
        new(new EntityTypeName("outbox"), _ => new OutboxState([]), Decide, Evolve);

    private static OutboxDecision Decide(OutboxState state, OutboxCommand command, OutboxContext ctx) =>
        command switch
        {
            SendMail request => ctx.None().Then(OutboxWork.Call(
                (MailService service) => service.Deliver(request.Name, Durable.Delivery, Durable.Token),
                Policy, with: request.Name, then: OnDelivered, gaveUp: OnGiveUp)),
        };

    private static OutboxDecision OnDelivered(OutboxState state, int attempt, string name, OutboxContext ctx) =>
        ctx.Persist(new Logged($"delivered:{name}:{attempt}"));

    private static OutboxDecision OnGiveUp(OutboxState state, string name, OutboxContext ctx) =>
        ctx.Persist(new Logged($"gaveup:{name}"));

    private static OutboxState Evolve(OutboxState state, OutboxEvent @event) =>
        @event switch
        {
            Logged l => new OutboxState(state.Log.Add(l.Line)),
        };
}
