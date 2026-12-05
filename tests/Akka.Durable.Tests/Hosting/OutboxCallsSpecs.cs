using Akka.Actor;
using Akka.Durable.Tests.Fixtures;
using Akka.Durable.Tests.Fixtures.Campaigns;
using Akka.Hosting;
using Akka.Reminders;
using Akka.Reminders.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

/// <summary>
/// Calls from an entity to a workflow when the entity is stopped: the wake brings it back with nobody touching it.
/// The effect time-out is long, so a call that the kill cuts off is still in flight at the kill.
/// </summary>
public abstract class OutboxCallsSpecs(ITestOutputHelper output) : EntityCallsKit(output)
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(6);

    // The wake of a call without a policy is due at time-out + 5 s, plus room for a slow machine.
    private static readonly TimeSpan Patience = CallTimeout + TimeSpan.FromSeconds(5) + TimeSpan.FromSeconds(20);

    protected override EntityOptions Options => EntityOptions.Default with { WorkTimeout = CallTimeout };

    protected SwitchableReminderStorage ReminderStore { get; } = new();

    protected override IReminderStorage CreateReminderStorage(ActorSystem system) => ReminderStore;

    private async Task Kill(string bill)
    {
        var entity = await EntityActor(bill);
        Watch(entity);
        entity.Tell(PoisonPill.Instance);
        await ExpectTerminatedAsync(entity, cancellationToken: TestCancellation);
    }

    /// <summary>Waits until the entity runs again, without sending it anything.</summary>
    private Task AwaitWoken(string bill) =>
        AwaitAssertAsync(async () => await EntityActor(bill), Patience, cancellationToken: TestCancellation);

    [Fact]
    public async Task A_start_recorded_and_cut_off_right_after_the_write_is_delivered_after_the_wake_with_nobody_touching_the_entity()
    {
        Calls.Fail("start", upTo: 1, Break.Hang); // the first attempt starts and goes no further
        await Issue("woken");
        await AwaitAttempts("start", 1);
        var wake = Assert.Single(await RemindersOf("woken"));
        Assert.Equal(new ReminderKey(WorkWake.Key), wake.Key); // and no reminder of its own for the start
        await Kill("woken");

        // Nothing asks for the entity. The wake starts it, and it delivers the start again.
        await AwaitCampaign<WorkflowRunning<CampaignState>>("woken");

        await AwaitNoReminders("woken");
        Assert.Equal(2, Calls.Count("start"));
        Assert.Equal(1, WorkflowStarts);
    }

    [Theory]
    [InlineData("notify")]
    [InlineData("cancel")]
    public async Task A_signal_cut_off_by_a_stop_is_retried_by_the_wake(string kind)
    {
        await Issue("cut-off");
        await AwaitCampaign<WorkflowRunning<CampaignState>>("cut-off");
        Calls.Fail(kind, upTo: 1, Break.Hang);
        if (kind == "notify") await Bill("cut-off").Ask(new PayBill(), AskCancellation(FirstAsk));
        else await Bill("cut-off").Ask(new StopCampaign("stop"), AskCancellation(FirstAsk));
        await AwaitAttempts(kind, 1);
        await Kill("cut-off");

        await AwaitWoken("cut-off");

        await AwaitCampaign<WorkflowFinished<CampaignOutcome>>("cut-off");
        await AwaitNoReminders("cut-off");
        await LetTimePass();
        Assert.Equal(2, Calls.Count(kind));
        Assert.Empty(await PendingWork<BillingCommand>("cut-off"));
    }

    [Fact]
    public async Task When_the_wake_cannot_be_stored_the_issuing_command_fails_and_writes_nothing_and_a_later_one_starts_the_workflow()
    {
        ReminderStore.Failing = true;

        await Assert.ThrowsAnyAsync<Exception>(() => Issue("refused"));

        ReminderStore.Failing = false;
        Assert.False((await Bill("refused").GetStateAsync(AskCancellation(FirstAsk))).State.Issued);
        Assert.Empty(Calls.Attempts);
        Assert.Empty(await PendingWork<BillingCommand>("refused"));
        Assert.IsType<WorkflowNotStarted>((await CampaignOf("refused")).Value);

        await Issue("refused");

        await AwaitCampaign<WorkflowRunning<CampaignState>>("refused");
        Assert.True((await Bill("refused").GetStateAsync(AskCancellation())).State.Issued);
        Assert.Equal(1, WorkflowStarts);
    }
}

public sealed class LocalOutboxCallsSpecs(ITestOutputHelper output) : OutboxCallsSpecs(output);

public sealed class ShardedOutboxCallsSpecs(ITestOutputHelper output) : OutboxCallsSpecs(output)
{
    protected override bool Sharded => true;
}

public sealed class OutboxStartupSpecs
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Missing_reminders_refuses_the_first_call_before_writing(bool withPolicy)
    {
        var ct = TestContext.Current.CancellationToken;
        var world = new ProbeWorld { ProbePolicy = _ => withPolicy ? Retry.Every(TimeSpan.FromSeconds(1), 3) : Retry.Once };
        using var host = new HostBuilder().ConfigureServices(services =>
        {
            services.AddDurableEntities().AddProbe(world);
            services.AddAkka("outbox-without-reminders", builder => builder
                .WithCustomSerializer(CounterSerializer.CreateSerializerDetails)
                .WithCustomSerializer(ProbeSerializer.CreateSerializerDetails)
                .WithDurableEntity(ProbeEntity.Definition(world)));
        }).Build();
        await host.StartAsync(ct);
        var refs = host.Services.GetRequiredService<IDurableEntityRefs<CounterCommand, CounterState, CounterEvent>>();
        var entity = refs.Get(new EntityId("counter"));
        var system = host.Services.GetRequiredService<ActorSystem>();
        var region = ActorRegistry.For(system).Get<EntityRegion<CounterCommand>>();
        var command = new Akka.Cluster.Sharding.ShardingEnvelope("counter", (CounterCommand)new NoHandler("issue:a"));
        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => region.Ask<object>(command, ct));
        Assert.Contains("Akka.Reminders is not configured", failure.Message);
        Assert.Equal(0, (await entity.GetStateAsync(ct)).SequenceNr);
        Assert.Empty(await entity.GetPendingWorkAsync(ct));
        Assert.Empty(world.ProbeCalls);
        await host.StopAsync(ct);
    }
}
