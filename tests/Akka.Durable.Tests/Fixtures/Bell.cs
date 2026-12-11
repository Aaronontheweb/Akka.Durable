using Akka.Actor;
using Akka.Serialization;
using Akka.Serialization.V2;
using System.Collections.Concurrent;
using System.Collections.Immutable;

namespace Akka.Durable.Tests.Fixtures.Bells;

using BellContext = DecisionContext<BellState, BellCommand, BellEvent>;
using BellDecision = Decision<BellCommand, BellEvent>;

public sealed record BellState(ImmutableArray<string> Log);
public sealed record Sound(string Kind, string Name);
public readonly union BellCommand(Sound);
public sealed record Heard(string Line);
public readonly union BellEvent(Heard);

public interface IBellEffect;

[AkkaSerializable(Manifest = "bell-ring-v1")]
public sealed record Ring([property: AkkaField(0)] string Name, [property: AkkaField(1)] int Volume) : IBellEffect;

[AkkaSerializable(Manifest = "bell-flash-v1")]
public sealed record Flash([property: AkkaField(0)] string Name) : IBellEffect;

[AkkaSerializable(Manifest = "bell-whisper-v1")]
public sealed record Whisper([property: AkkaField(0)] string Name) : IBellEffect;

[AkkaSerializable(Manifest = "bell-bell-completed-v1")]
public sealed record BellCompleted([property: AkkaField(0)] string Line) : IBellEffect;

[AkkaSerializer<IBellEffect>("bell-effect-test", 22700)]
public sealed partial class BellEffectsSerializer : AkkaSerializer
{
    public static partial SerializerDetails CreateSerializerDetails(ExtendedActorSystem system);
}

public sealed record Sounded(string Name);
public readonly union SoundAnswer(Sounded);

public sealed class BellWorld
{
    public ConcurrentQueue<(object Request, WorkDelivery Delivery)> Calls { get; } = new();
    public Func<object, WorkDelivery, CancellationToken, Task> OnCall { get; set; } = (_, _, _) => Task.CompletedTask;
    public bool ReturnEmptyAnswer { get; set; }

    internal async Task<SoundAnswer> Answer(object request, string name, WorkDelivery delivery, CancellationToken ct)
    {
        Calls.Enqueue((request, delivery));
        await OnCall(request, delivery, ct);
        return ReturnEmptyAnswer ? default(SoundAnswer) : (SoundAnswer)new Sounded(name);
    }
}

public sealed class BellService(BellWorld world)
{
    public Task<SoundAnswer> Ring(string name, int volume, WorkDelivery delivery, CancellationToken ct) =>
        world.Answer(new Ring(name, volume), name, delivery, ct);

    public Task<SoundAnswer> Flash(string name, WorkDelivery delivery, CancellationToken ct) =>
        world.Answer(new Flash(name), name, delivery, ct);

    public Task Whisper(string name, WorkDelivery delivery, CancellationToken ct) =>
        world.Answer(new Whisper(name), name, delivery, ct);
}

public static class Bell
{
    public static readonly EntityDefinition<BellState, BellCommand, BellEvent, BellCompleted> Definition =
        new EntityDefinition<BellState, BellCommand, BellEvent, BellCompleted>(new EntityTypeName("bell"), _ => new BellState([]), Decide, OnOutcome,
            (state, e) => e switch { Heard heard => new BellState(state.Log.Add(heard.Line)) },
        effects: effects => effects
            .Effect((BellService service, Ring e) => service.Ring(e.Name, e.Volume, Durable.Delivery, Durable.Token),
                answer: (e, _) => new BellCompleted($"sounded:{e.Name}"),
                gaveUp: (e, g) => new BellCompleted($"ring-failed:{e.Name}:{g.Reason}"), retry: Retry.Once)
            .Effect((BellService service, Flash e) => service.Flash(e.Name, Durable.Delivery, Durable.Token),
                answer: (e, _) => new BellCompleted($"sounded:{e.Name}"),
                gaveUp: (e, _) => new BellCompleted($"flash-failed:{e.Name}"),
                retry: Retry.Every(TimeSpan.FromMilliseconds(100), 3))
            .Effect((BellService service, Whisper e) => service.Whisper(e.Name, Durable.Delivery, Durable.Token),
                gaveUp: (e, _) => new BellCompleted($"whisper-failed:{e.Name}"), retry: Retry.Once));

    private static BellDecision Decide(BellState state, BellCommand command, BellContext context) =>
        command switch
        {
            Sound { Kind: "ring" } request => context.Persist(new Heard($"asked:{request.Name}")).Then(Ring(request.Name, 3)),
            Sound { Kind: "flash" } request => context.Persist(new Heard($"asked:{request.Name}")).Then(Flash(request.Name)),
            Sound request => context.Persist(new Heard($"asked:{request.Name}")).Then(Whisper(request.Name)),
        };

    private static BellDecision OnOutcome(
        BellState state, BellCompleted done, BellContext context) =>
        context.Persist(new Heard(done.Line));

    public static WorkItem Ring(string name, int volume) => Work.Issue(new Ring(name, volume));

    public static WorkItem Flash(string name) => Work.Issue(new Flash(name));

    public static WorkItem Whisper(string name) => Work.Issue(new Whisper(name));
}
