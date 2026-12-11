using Akka.Actor;
using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Akka.Durable.Tests.Fixtures.Bells;
using Akka.Hosting;
using Akka.Hosting.TestKit;
using Akka.Persistence;
using Akka.Reminders;
using Akka.Reminders.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests;

/// <summary>
/// The bell entity on the entity actor itself, on the Akka.Persistence TestKit journal. The bell's effects are plain
/// records, and its definition has one <c>GaveUp</c> for all of them.
/// </summary>
public abstract class BellActorSpec(ITestOutputHelper output) : PersistenceTestKit(output: output)
{
    protected static readonly TimeSpan Patience = TimeSpan.FromSeconds(15);

    protected static CancellationToken Ct => TestContext.Current.CancellationToken;

    protected BellWorld World { get; } = new();

    protected override void ConfigureServices(HostBuilderContext context, IServiceCollection services) =>
        services.AddSingleton(World).AddScoped<BellService>();

    private readonly SpawnedEntityResolver _resolver = new();
    protected override void ConfigureAkka(AkkaConfigurationBuilder builder, IServiceProvider provider)
    {
        base.ConfigureAkka(builder, provider);
        builder.WithCustomSerializer(BellEffectsSerializer.CreateSerializerDetails).WithLocalReminders(reminders => reminders
            .WithStorage(_ => new InMemoryReminderStorage())
            .WithResolver(_ => _resolver));
    }

    /// <summary>The definition the entity runs with.</summary>
    protected virtual EntityDefinition<BellState, BellCommand, BellEvent> Definition(EntityOptions? options) =>
        Bell.Definition with { Options = options };

    protected IActorRef Spawn(string id, EntityOptions? options = null)
    {
        var entityId = new EntityId(id);
        var definition = Definition(options);
        var services = Host.Services;
        var time = Sys.Scheduler;
        return _resolver.Spawn(Sys, id, Props.Create(() =>
            new EntityActor<BellState, BellCommand, BellEvent>(entityId, definition, services, time)));
    }

    // Typed as the union so the case record is boxed as a BellCommand.
    protected void Send(IActorRef entity, BellCommand command) => entity.Tell(command, TestActor);

    protected async Task<StateSnapshot<BellState>> SnapshotOf(IActorRef entity)
    {
        entity.Tell(GetEntityState.Instance, TestActor);
        var reply = await ExpectMsgAsync<EntityStateReply>(cancellationToken: Ct);
        return new StateSnapshot<BellState>(Assert.IsType<BellState>(reply.State), reply.SequenceNr);
    }

    protected async Task<string[]> LogOf(IActorRef entity) => [.. (await SnapshotOf(entity)).State.Log];

    protected async Task<PendingWorkGroup[]> PendingOf(IActorRef entity)
    {
        entity.Tell(GetPendingWork.Instance, TestActor);
        return [.. (await ExpectMsgAsync<PendingWorkReply>(cancellationToken: Ct)).Groups];
    }

    protected Task AwaitLog(IActorRef entity, Func<string[], bool> done) =>
        AwaitAssertAsync(async () => Assert.True(done(await LogOf(entity))), Patience, cancellationToken: Ct);

    protected Task AwaitCalls(int count) =>
        AwaitAssertAsync(() => Assert.Equal(count, World.Calls.Count), Patience, cancellationToken: Ct);

    protected async Task Kill(IActorRef entity)
    {
        Watch(entity);
        entity.Tell(PoisonPill.Instance);
        await ExpectTerminatedAsync(entity, cancellationToken: Ct);
    }

    /// <summary>Every entry the journal holds for a persistence id, with its sequence number.</summary>
    protected async Task<(long SequenceNr, object Payload)[]> ReadRows(string persistenceId)
    {
        var probe = CreateTestProbe();
        Sys.ActorOf(Props.Create(() => new BellRowReader(persistenceId, probe.Ref)));
        return await probe.ExpectMsgAsync<(long, object)[]>(cancellationToken: Ct);
    }

    protected static Task Hang(CancellationToken ct) => Task.Delay(Timeout.Infinite, ct);
}

/// <summary>
/// The give-up of an entity's effect, for each <see cref="WorkGiveUpReason"/>: the definition's <c>GaveUp</c> function is
/// given the effect as it was issued, the reason and the attempts, and <c>Decide</c> gets the command it returns.
/// </summary>
public sealed class GiveUpMappingSpecs(ITestOutputHelper output) : BellActorSpec(output)
{
    private static EntityOptions ShortTimeout => EntityOptions.Default with { WorkTimeout = TimeSpan.FromMilliseconds(300) };

    [Theory]
    [InlineData("throw", WorkGiveUpReason.RetriesExhausted)]
    [InlineData("nothing", WorkGiveUpReason.RetriesExhausted)] // an answer that is the empty union is no answer
    [InlineData("hang", WorkGiveUpReason.OutcomeUnknown)] // past EntityOptions.WorkTimeout: the service may still finish
    public async Task A_call_that_fails_or_runs_out_of_time_invokes_its_give_up(
        string how, WorkGiveUpReason reason)
    {
        World.ReturnEmptyAnswer = how == "nothing";
        World.OnCall = (_, _, ct) => how switch
        {
            "throw" => throw new InvalidOperationException("boom"),
            "hang" => Hang(ct),
            _ => Task.CompletedTask,
        };
        var entity = Spawn("one-attempt", ShortTimeout);

        Send(entity, new Sound("ring", "a"));

        await AwaitLog(entity, log => log.Length == 2);
        Assert.Equal(new Ring("a", Volume: 3), Assert.Single(World.Calls).Request);
        Assert.Equal(["asked:a", $"ring-failed:a:{reason}"], await LogOf(entity));
        Assert.Empty(await PendingOf(entity));
        Assert.Single(World.Calls);
    }

    [Fact]
    public async Task Once_work_cut_off_by_a_restart_invokes_its_give_up()
    {
        World.OnCall = (_, _, ct) => Hang(ct);
        var entity = Spawn("interrupted");
        Send(entity, new Sound("ring", "a"));
        await AwaitCalls(1);
        await Kill(entity);

        // The new incarnation has only the journaled effect. It cannot know whether the call did its work,
        // so it gives up with OutcomeUnknown before it answers.
        var recovered = Spawn("interrupted");
        var log = await LogOf(recovered);

        Assert.Equal(["asked:a", "ring-failed:a:OutcomeUnknown"], log);
        Assert.Empty(await PendingOf(recovered));
        Assert.Single(World.Calls); // not run again
    }

    [Fact]
    public async Task A_bounded_call_gives_up_after_its_last_attempt()
    {
        World.OnCall = (_, delivery, _) => throw new InvalidOperationException($"refused {delivery.Attempt}");
        var entity = Spawn("exhausted", ShortTimeout);

        Send(entity, new Sound("flash", "b"));

        await AwaitLog(entity, log => log.Length == 2);
        Assert.Equal([1, 2, 3], World.Calls.Select(call => call.Delivery.Attempt));
        Assert.All(World.Calls, call => Assert.Equal(new Flash("b"), call.Request));
        Assert.Equal(["asked:b", "flash-failed:b"], await LogOf(entity));
        Assert.Empty(await PendingOf(entity));
    }

    [Fact]
    public async Task Each_call_invokes_its_own_named_give_up()
    {
        World.OnCall = (_, _, _) => throw new InvalidOperationException("boom");
        var entity = Spawn("two-effects");

        Send(entity, new Sound("ring", "a")); // the effect Decide has an arm for
        Send(entity, new Sound("whisper", "w")); // a handler with no answer: the arm for every other effect

        await AwaitLog(entity, log => log.Length == 4);
        var log = await LogOf(entity);
        Assert.Contains("ring-failed:a:RetriesExhausted", log);
        Assert.Contains("whisper-failed:w", log);
        Assert.Equal(2, World.Calls.Count);
        Assert.Empty(await PendingOf(entity));
    }
}

/// <summary>The same two arms of the bell's Decide, through <c>DeciderScenario.WhenGaveUp</c>. No ActorSystem.</summary>
public sealed class GiveUpByEffectDeciderSpecs
{
    [Fact]
    public void The_scenario_drives_each_named_give_up_with_its_context()
    {
        var scenario = DeciderScenario.For(Bell.Definition).Given(new Heard("asked:a"));
        scenario.WhenWorkGaveUp(Bell.Ring("a", 9))
            .ThenPersisted(new Heard("ring-failed:a:RetriesExhausted"))
            .ThenState(state => Assert.Equal(["asked:a", "ring-failed:a:RetriesExhausted"], state.Log));
        scenario.WhenWorkGaveUp(Bell.Whisper("w")).ThenPersisted(new Heard("whisper-failed:w"));
        scenario.WhenWorkGaveUp(Bell.Flash("b")).ThenPersisted(new Heard("flash-failed:b"));
    }
}

/// <summary>Replays a persistence id and reports each entry with its sequence number.</summary>
internal sealed class BellRowReader : ReceivePersistentActor
{
    public BellRowReader(string persistenceId, IActorRef replyTo)
    {
        PersistenceId = persistenceId;
        var rows = new List<(long, object)>();
        Recover<RecoveryCompleted>(_ => replyTo.Tell(rows.ToArray()));
        Recover<object>(entry => rows.Add((LastSequenceNr, entry)));
    }

    public override string PersistenceId { get; }
}
