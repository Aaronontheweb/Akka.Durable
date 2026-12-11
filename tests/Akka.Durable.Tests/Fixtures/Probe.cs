using System.Collections.Concurrent;
using Akka.Actor;
using Akka.Serialization;
using Akka.Serialization.V2;
using Microsoft.Extensions.DependencyInjection;

namespace Akka.Durable.Tests.Fixtures;

using CounterContext = DecisionContext<CounterState, CounterCommand, CounterEvent>;
using CounterDecision = Decision<CounterCommand, CounterEvent>;

// A counter whose Decide is scripted by the text of a NoHandler command. It lets one spec issue several effects,
// chain them, hold a handler open and see every command that Decide received, in order. The counter's own
// definition does the rest.

public interface IProbeProtocol;

/// <summary>An effect whose handler returns an answer.</summary>
[AkkaSerializable(Manifest = "probe-effect-v1")]
public sealed record Probe([property: AkkaField(0)] string Name) : IProbeProtocol;

[AkkaSerializable(Manifest = "probe-once-v1")]
public sealed record ShortProbe([property: AkkaField(0)] Probe Request) : IProbeProtocol;

/// <summary>An effect whose handler has no answer.</summary>
[AkkaSerializable(Manifest = "probe-note-v1")]
public sealed record Note([property: AkkaField(0)] string Name) : IProbeProtocol;

/// <summary>An effect type that nobody registered a handler for.</summary>
[AkkaSerializable(Manifest = "probe-unrouted-v1", AllowEmpty = true)]
public sealed record Unrouted : IProbeProtocol;

[AkkaSerializer<IProbeProtocol>("probe-test", 22609)]
public sealed partial class ProbeSerializer : AkkaSerializer
{
    public static partial SerializerDetails CreateSerializerDetails(ExtendedActorSystem system);
}

[AkkaSerializable(Manifest = "probe-answered-v1")]
public sealed record ProbeAnswered([property: AkkaField(0)] CounterCommand Command) : ICounterProtocol;

[AkkaSerializable(Manifest = "probe-failed-v1")]
public sealed record ProbeFailed([property: AkkaField(0)] string Name) : ICounterProtocol;

/// <summary>What the handlers saw and how they behave. One for each test host.</summary>
public sealed class ProbeWorld
{
    private readonly ConcurrentDictionary<string, TaskCompletionSource> _holds = new();

    public RetryPolicy ProbePolicy { get; set; } = Retry.Once;
    public RetryPolicy NotePolicy { get; set; } = Retry.Once;

    /// <summary>Every command Decide received, as text, in order.</summary>
    public ConcurrentQueue<string> Decided { get; } = new();

    public ConcurrentQueue<(Probe Effect, WorkDelivery Delivery)> ProbeCalls { get; } = new();

    public ConcurrentQueue<(Note Effect, WorkDelivery Delivery)> NoteCalls { get; } = new();

    /// <summary>What the handler of <see cref="Probe"/> does after it was let go. Default: answers <c>answer:Name</c>.</summary>
    public Func<Probe, CancellationToken, Task<CounterCommand>>? OnProbe { get; set; }

    public Func<Note, CancellationToken, Task>? OnNote { get; set; }

    /// <summary>The decision on a give-up whose text starts with the key. Default: persists it.</summary>
    public Func<string, CounterContext, Decision<CounterCommand, CounterEvent>?>? OnGaveUp { get; set; }

    public void Hold(params string[] names)
    {
        foreach (var name in names) _holds[name] = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    public void Release(string name) => _holds[name].TrySetResult();

    internal Task WaitForRelease(string name, CancellationToken ct) =>
        _holds.TryGetValue(name, out var hold) ? hold.Task.WaitAsync(ct) : Task.CompletedTask;

    public string[] DecidedNow => [.. Decided];
}

public sealed class ProbeService(ProbeWorld world)
{
    public async Task<CounterCommand> Call(Probe effect, WorkDelivery delivery, CancellationToken cancellationToken)
    {
        world.ProbeCalls.Enqueue((effect, delivery));
        await world.WaitForRelease(effect.Name, cancellationToken);
        return world.OnProbe is { } script
            ? await script(effect, cancellationToken)
            : new NoHandler($"answer:{effect.Name}");
    }
}

public sealed class NoteService(ProbeWorld world)
{
    public async Task Call(Note effect, WorkDelivery delivery, CancellationToken cancellationToken)
    {
        world.NoteCalls.Enqueue((effect, delivery));
        await world.WaitForRelease(effect.Name, cancellationToken);
        if (world.OnNote is { } script) await script(effect, cancellationToken);
    }
}

public static class ProbeEntity
{
    public static IServiceCollection AddProbe(this IServiceCollection services, ProbeWorld world)
    {
        return services.AddCounterServices().AddSingleton(world).AddScoped<ProbeService>().AddScoped<NoteService>();
    }

    public static EntityDefinition<CounterState, CounterCommand, CounterEvent> Definition(
        ProbeWorld world, EntityOptions? options = null, RetryPolicy? computePolicy = null)
    {
        var definition = Counter.CreateDefinition(effects: effects => effects
            .Effect((ProbeService service, Probe e) => service.Call(e, Durable.Delivery, Durable.Token),
                answer: (_, answer) => new ProbeAnswered(answer), gaveUp: (e, _) => new ProbeFailed(e.Name), retry: world.ProbePolicy)
            .Effect((ProbeService service, ShortProbe e) => service.Call(e.Request, Durable.Delivery, Durable.Token),
                answer: (_, answer) => new ProbeAnswered(answer), gaveUp: (e, _) => new ProbeFailed(e.Request.Name), retry: Retry.Once)
            .Effect((NoteService service, Note e) => service.Call(e, Durable.Delivery, Durable.Token),
                gaveUp: (e, _) => new ProbeFailed(e.Name), retry: world.NotePolicy)) with
        {
            Decide = (state, command, ctx) => Decide(world, state, command, ctx),
            OnOutcome = (state, outcome, ctx) => OnOutcome(world, state, outcome, ctx),
            Options = options ?? EntityOptions.Default,
        };
        return definition.WithComputeRetry(computePolicy ?? Retry.Once);
    }

    public static WorkItem CallProbe(string name) => name == "short"
        ? Work.Issue(new ShortProbe(new Probe(name)))
        : Work.Issue(new Probe(name));

    private static CounterDecision OnAnswer(ProbeWorld world, CounterState state, CounterCommand answer, CounterContext ctx)
    {
        world.Decided.Enqueue(Describe(answer));
        if (answer is NoHandler { Note: ['a', 'n', 's', 'w', 'e', 'r', ':', ..] })
            return state.Locked ? ctx.Stash() : ctx.Persist(new Incremented(1));
        if (answer is NoHandler { Note: "explode" })
            throw new InvalidOperationException("Decide rejected this result.");
        if (answer is NoHandler { Note: ['i', 's', 's', 'u', 'e', ':', .. var name] })
            return ctx.Persist(new Incremented(100)).Then(CallProbe(name));
        return answer is Unsupported ? ctx.Unhandled() : ctx.Ignore();
    }

    private static CounterDecision OnGiveUp(ProbeWorld world, string name, CounterContext ctx)
    {
        var what = $"{name}:gave up";
        world.Decided.Enqueue($"gaveup:{what}");
        return world.OnGaveUp?.Invoke(what, ctx) ?? ctx.Persist(new GaveUpNoted(what, EndsServiceIncrement: false));
    }

    private static string Describe(CounterCommand command) => command.Value switch
    {
        NoHandler n => n.Note,
        Increment i => $"increment:{i.By}",
        var other => other?.GetType().Name ?? "empty",
    };

    private static Decision<CounterCommand, CounterEvent> Decide(
        ProbeWorld world, CounterState state, CounterCommand command, CounterContext ctx)
    {
        world.Decided.Enqueue(Describe(command));
        switch (command)
        {
            // "issue:a": one event and one effect. "issue2:a,b": two effects and no event.
            case NoHandler { Note: ['i', 's', 's', 'u', 'e', ':', .. var name] }:
                return ctx.Persist(new Incremented(100)).Then(CallProbe(name));
            case NoHandler { Note: ['i', 's', 's', 'u', 'e', '2', ':', .. var names] }:
                var pair = names.Split(',');
                return ctx.None().Then(CallProbe(pair[0]), CallProbe(pair[1]));
            case NoHandler { Note: ['n', 'o', 't', 'e', ':', .. var name] }:
                return ctx.None().Then(Work.Issue(new Note(name)));
            case NoHandler { Note: ['m', 'a', 'n', 'y', ':', .. var count] }:
                var many = ctx.None();
                for (var i = 0; i < int.Parse(count); i++) many = many.Then(CallProbe($"e{i}"));
                return many;
            case NoHandler { Note: ['l', 'a', 't', 'e', 'r', ':', .. var name] }:
                return ctx.None().Schedule("later", TimeSpan.FromMilliseconds(100), new NoHandler($"issue:{name}"));
            case NoHandler { Note: "unrouted" }:
                return ctx.Persist(new Incremented(100)).Then(Work.Issue<object>(new Unrouted()));

            // An answer: one event of its own. A locked counter stashes it, like any increment.
            case NoHandler { Note: ['a', 'n', 's', 'w', 'e', 'r', ':', ..] } when state.Locked:
                return ctx.Stash();
            case NoHandler { Note: ['a', 'n', 's', 'w', 'e', 'r', ':', ..] }:
                return ctx.Persist(new Incremented(1));
            case NoHandler { Note: "explode" }:
                throw new InvalidOperationException("Decide cannot decide this.");
            case NoHandler { Note: "ping" }:
                return ctx.Ignore();

        }

        return Counter.Decide(state, command, ctx);
    }

    private static CounterDecision OnOutcome(ProbeWorld world, CounterState state, CounterOutcome outcome, CounterContext ctx) =>
        outcome switch
        {
            ProbeAnswered answered => OnAnswer(world, state, answered.Command, ctx),
            ProbeFailed failed => OnGiveUp(world, failed.Name, ctx),
            EffectGaveUpNoted gaveUp => OnCounterGiveUp(world, state, outcome, gaveUp, ctx),
            _ => Counter.OnOutcome(state, outcome, ctx),
        };

    private static CounterDecision OnCounterGiveUp(ProbeWorld world, CounterState state, CounterOutcome outcome,
        EffectGaveUpNoted gaveUp, CounterContext ctx)
    {
        world.Decided.Enqueue($"gaveup:{gaveUp.What}");
        return world.OnGaveUp?.Invoke(gaveUp.What, ctx) ?? Counter.OnOutcome(state, outcome, ctx);
    }
}
