using System.Collections.Concurrent;
using System.Collections.Immutable;

namespace Akka.Durable.Tests.Fixtures.Bells;

using BellContext = DecisionContext<BellState, BellCommand, BellEvent>;
using BellDecision = Decision<BellCommand, BellEvent>;
using BellWork = Work<BellState, BellCommand, BellEvent>;

public sealed record BellState(ImmutableArray<string> Log);
public sealed record Sound(string Kind, string Name);
public readonly union BellCommand(Sound);
public sealed record Heard(string Line);
public readonly union BellEvent(Heard);

public sealed record Ring(string Name, int Volume);
public sealed record Flash(string Name);
public sealed record Whisper(string Name);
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
    public static readonly EntityDefinition<BellState, BellCommand, BellEvent> Definition =
        new(new EntityTypeName("bell"), _ => new BellState([]), Decide,
            (state, e) => e switch { Heard heard => new BellState(state.Log.Add(heard.Line)) });

    private static BellDecision Decide(BellState state, BellCommand command, BellContext context) =>
        command switch
        {
            Sound { Kind: "ring" } request => context.Persist(new Heard($"asked:{request.Name}")).Then(Ring(request.Name, 3)),
            Sound { Kind: "flash" } request => context.Persist(new Heard($"asked:{request.Name}")).Then(Flash(request.Name)),
            Sound request => context.Persist(new Heard($"asked:{request.Name}")).Then(Whisper(request.Name)),
        };

    public static BellWork Ring(string name, int volume) =>
        BellWork.Call((BellService service) => service.Ring(name, volume, Durable.Delivery, Durable.Token),
            Retry.Once, with: name, then: OnSounded, gaveUp: OnRingFailure);

    public static BellWork Flash(string name) =>
        BellWork.Call((BellService service) => service.Flash(name, Durable.Delivery, Durable.Token),
            Retry.Every(TimeSpan.FromMilliseconds(100), 3), with: name, then: OnSounded, gaveUp: OnFlashFailure);

    public static BellWork Whisper(string name) =>
        BellWork.Call((BellService service) => service.Whisper(name, Durable.Delivery, Durable.Token),
            Retry.Once, with: name, gaveUp: OnWhisperFailure);

    private static BellDecision OnSounded(BellState state, SoundAnswer answer, string name, BellContext context) =>
        context.Persist(new Heard($"sounded:{name}"));

    private static BellDecision OnRingFailure(BellState state, string name, BellContext context) =>
        context.Persist(new Heard($"ring-failed:{name}"));

    private static BellDecision OnFlashFailure(BellState state, string name, BellContext context) =>
        context.Persist(new Heard($"flash-failed:{name}"));

    private static BellDecision OnWhisperFailure(BellState state, string name, BellContext context) =>
        context.Persist(new Heard($"whisper-failed:{name}"));
}
