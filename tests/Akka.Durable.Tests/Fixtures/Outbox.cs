using Akka.Actor;
using Akka.Serialization;
using Akka.Serialization.V2;
using System.Collections.Concurrent;
using System.Collections.Immutable;

namespace Akka.Durable.Tests.Fixtures;

using OutboxContext = DecisionContext<OutboxState, OutboxCommand, OutboxEvent>;
using OutboxDecision = Decision<OutboxCommand, OutboxEvent>;

public sealed record OutboxState(ImmutableArray<string> Log);
public interface IMailEffect;

[AkkaSerializable(Manifest = "outbox-send-mail-v1")]
public sealed record SendMail([property: AkkaField(0)] string Name) : IMailEffect;

[AkkaSerializable(Manifest = "outbox-mail-completed-v1")]
public sealed record MailCompleted([property: AkkaField(0)] string Line) : IMailEffect;

[AkkaSerializer<IMailEffect>("outbox-effect-test", 22701)]
public sealed partial class MailEffectsSerializer : AkkaSerializer
{
    public static partial SerializerDetails CreateSerializerDetails(ExtendedActorSystem system);
}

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

    public static readonly EntityDefinition<OutboxState, OutboxCommand, OutboxEvent, MailCompleted> Definition =
        new EntityDefinition<OutboxState, OutboxCommand, OutboxEvent, MailCompleted>(
            new EntityTypeName("outbox"), _ => new OutboxState([]), Decide, OnOutcome, Evolve,
        effects: effects => effects
            .Effect((MailService service, SendMail e) => service.Deliver(e.Name, Durable.Delivery, Durable.Token),
                answer: (e, attempt) => new MailCompleted($"delivered:{e.Name}:{attempt}"),
                gaveUp: (e, _) => new MailCompleted($"gaveup:{e.Name}"), retry: Policy));

    private static OutboxDecision OnOutcome(
        OutboxState state, MailCompleted done, OutboxContext ctx) =>
        ctx.Persist(new Logged(done.Line));

    private static OutboxDecision Decide(OutboxState state, OutboxCommand command, OutboxContext ctx) =>
        command switch
        {
            SendMail request => ctx.Then(Work.Issue(request)),
        };

    private static OutboxState Evolve(OutboxState state, OutboxEvent @event) =>
        @event switch
        {
            Logged l => new OutboxState(state.Log.Add(l.Line)),
        };
}
