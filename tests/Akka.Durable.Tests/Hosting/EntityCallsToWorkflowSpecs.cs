using Akka.Durable.Tests.Fixtures;
using Akka.Durable.Tests.Fixtures.Campaigns;
using Akka.Event;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

/// <summary>
/// Recorded starts and signals from an entity to a workflow. Each uses the workflow's acknowledgement to settle.
/// </summary>
public abstract class EntityCallsSpecs(ITestOutputHelper output) : EntityCallsKit(output)
{
    // Each Quiet window proves that a call is not repeated.

    [Fact]
    public async Task A_start_and_a_payment_signal_settle_when_the_workflow_acknowledges_them()
    {
        await Issue("s1");
        await AwaitCampaign<WorkflowRunning<CampaignState>>("s1");

        await Bill("s1").Ask(new PayBill(), AskCancellation(FirstAsk));

        await AwaitNoReminders("s1");
        await AwaitCampaign<WorkflowFinished<CampaignOutcome>>("s1", finished => Assert.IsType<PaidInFull>(finished.Outcome.Value));
    }

    [Fact]
    public async Task A_start_that_gets_no_answer_is_issued_again_until_it_is_answered()
    {
        Calls.Fail("start", upTo: 1, Break.Throw);

        await Issue("s2");

        await AwaitCampaign<WorkflowRunning<CampaignState>>("s2");
        await AwaitNoReminders("s2");
        Assert.Equal(2, Calls.Count("start"));
    }
}

public sealed class LocalEntityCallsSpecs(ITestOutputHelper output) : EntityCallsSpecs(output)
{
    [Fact]
    public async Task Two_starts_of_one_workflow_start_it_once_and_leave_nothing_pending()
    {
        await Issue("twice");
        await AwaitCampaign<WorkflowRunning<CampaignState>>("twice");
        await Issue("twice");

        await AwaitNoReminders("twice");
        await LetTimePass();

        Assert.Equal(1, WorkflowStarts);
        Assert.Equal(2, Calls.Count("start"));
        Assert.Empty(await PendingWork<BillingCommand>("twice"));
        Assert.IsType<WorkflowRunning<CampaignState>>((await CampaignOf("twice")).Value);
    }

    [Fact]
    public async Task Two_starts_issued_at_the_same_time_start_the_workflow_once_and_leave_nothing_pending()
    {
        // Both decisions are made before either start is answered.
        Bill("both").Tell(new IssueBill(FarAway));
        Bill("both").Tell(new IssueBill(FarAway));

        await AwaitAttempts("start", 2);
        await AwaitNoReminders("both");
        await LetTimePass();

        Assert.Equal(1, WorkflowStarts);
        Assert.Equal(2, Calls.Count("start"));
        Assert.Empty(await PendingWork<BillingCommand>("both"));
    }

    [Fact]
    public async Task A_start_of_a_finished_workflow_is_answered_as_finished_and_not_repeated()
    {
        // Someone else started the workflow and it finished.
        var campaign = Campaigns("done");
        await campaign.Start(Billing.InputOf(new EntityId("done"), FarAway), TestCancellation);
        await campaign.Cancel("first", "tester", TestCancellation);

        await Issue("done");

        await AwaitNoReminders("done");
        await LetTimePass();

        Assert.Equal(1, Calls.Count("start"));
        Assert.Equal(1, WorkflowStarts);
        var finished = Assert.IsType<WorkflowFinished<CampaignOutcome>>((await CampaignOf("done")).Value);
        Assert.Equal("first", Assert.IsType<CampaignStopped>(finished.Outcome.Value).Reason);
    }

    [Theory]
    [InlineData(Break.Throw)]
    [InlineData(Break.Hang)]
    [InlineData(Break.LoseAnswer)]
    public async Task A_start_with_no_answer_is_issued_again_after_a_wait_until_answered_and_then_stops(Break how)
    {
        var log = Errors();
        Calls.Fail("start", upTo: 2, how);

        await Issue("retry");

        // The wake is stored meanwhile.
        await AwaitAssertAsync(async () => Assert.NotEmpty(await RemindersOf("retry")), cancellationToken: TestCancellation);
        await AwaitCampaign<WorkflowRunning<CampaignState>>("retry");
        await AwaitNoReminders("retry");
        await LetTimePass();

        var attempts = Calls.Attempts.Where(a => a.Kind == "start").ToList();
        Assert.Equal(3, attempts.Count);
        // Not a loop: each attempt waits at least the policy's first wait of one second.
        Assert.All(attempts.Zip(attempts.Skip(1)), pair => Assert.True(pair.Item2.At - pair.Item1.At >= TimeSpan.FromMilliseconds(900),
            $"The start was issued again after {pair.Item2.At - pair.Item1.At}."));
        // A lost answer means the workflow had started; the repeat is answered "already running".
        Assert.Equal(1, WorkflowStarts);
    }

    [Theory]
    [InlineData("notify")]
    [InlineData("cancel")]
    public async Task A_signal_for_a_workflow_that_has_not_started_stays_pending_until_start(string kind)
    {
        await TellKind("never", kind);

        await AwaitAttempts(kind, 2);
        Assert.Single(await PendingWork<BillingCommand>("never"));
        Assert.IsType<WorkflowNotStarted>((await CampaignOf("never")).Value);
        await Issue("never");
        await AwaitCampaign<WorkflowFinished<CampaignOutcome>>("never");
        await AwaitNoReminders("never");
    }

    [Theory]
    [InlineData("notify", Break.Throw)]
    [InlineData("notify", Break.Hang)]
    [InlineData("cancel", Break.Throw)]
    [InlineData("cancel", Break.Hang)]
    public async Task A_signal_that_fails_or_times_out_is_retried_until_acknowledged(string kind, Break how)
    {
        await Issue("once");
        await AwaitCampaign<WorkflowRunning<CampaignState>>("once");
        Calls.Fail(kind, upTo: 1, how);

        await TellKind("once", kind);

        await AwaitCampaign<WorkflowFinished<CampaignOutcome>>("once");
        await AwaitNoReminders("once");
        await LetTimePass();
        Assert.Equal(2, Calls.Count(kind));
    }

    [Theory]
    [InlineData("notify", "PaidInFull")]
    [InlineData("cancel", "CampaignStopped")]
    public async Task A_signal_whose_answer_is_lost_is_retried_and_settles(string kind, string outcome)
    {
        await Issue("lost");
        await AwaitCampaign<WorkflowRunning<CampaignState>>("lost");
        Calls.Fail(kind, upTo: 1, Break.LoseAnswer);

        await TellKind("lost", kind);

        await AwaitNoReminders("lost");
        await LetTimePass();
        Assert.Equal(2, Calls.Count(kind));
        var finished = Assert.IsType<WorkflowFinished<CampaignOutcome>>((await CampaignOf("lost")).Value);
        Assert.Equal(outcome, finished.Outcome.Value!.GetType().Name);
    }

    private async Task TellKind(string bill, string kind)
    {
        if (kind == "notify") await Bill(bill).Ask(new PayBill(), AskCancellation());
        else await Bill(bill).Ask(new StopCampaign("stop"), AskCancellation());
    }
}

public sealed class ShardedEntityCallsSpecs(ITestOutputHelper output) : EntityCallsSpecs(output)
{
    protected override bool Sharded => true;
}

/// <summary>
/// An entity that is passivated when it is idle, with a long effect time-out. A call in flight keeps it up.
/// </summary>
public sealed class LocalEntityCallsInFlightSpecs(ITestOutputHelper output) : EntityCallsKit(output)
{
    private static readonly TimeSpan IdleTimeout = TimeSpan.FromSeconds(1);

    protected override EntityOptions Options =>
        EntityOptions.Default with { WorkTimeout = TimeSpan.FromSeconds(30), PassivateIdleAfter = IdleTimeout };

    [Theory]
    [InlineData("start")]
    [InlineData("notify")]
    [InlineData("cancel")]
    public async Task An_idle_entity_is_not_passivated_while_a_call_is_in_flight_and_the_call_completes(string kind)
    {
        const string bill = "idle";
        if (kind != "start")
            await Campaigns(bill).Start(Billing.InputOf(new EntityId(bill), FarAway), TestCancellation);
        var gate = Calls.Hold(kind);

        switch (kind)
        {
            case "start": await Issue(bill); break;
            case "notify": await Bill(bill).Ask(new PayBill(), AskCancellation()); break;
            default: await Bill(bill).Ask(new StopCampaign("stop"), AskCancellation()); break;
        }

        await AwaitAttempts(kind, 1);
        var entity = await EntityActor(bill);
        Watch(entity);
        // Several idle time-outs: the host asks the entity to stop, and the entity stays up.
        await ExpectNoMsgAsync(IdleTimeout * 3, TestCancellation);
        gate.SetResult();

        // The stop was deferred, not dropped.
        await ExpectTerminatedAsync(entity, TimeSpan.FromSeconds(15), cancellationToken: TestCancellation);

        // The answer was handled before the entity stopped: the new incarnation recovers it from the journal.
        if (kind == "start") await AwaitCampaign<WorkflowRunning<CampaignState>>(bill);
        else await AwaitCampaign<WorkflowFinished<CampaignOutcome>>(bill);

        await AwaitNoReminders(bill);
        Assert.Equal(1, Calls.Count(kind));
    }
}

/// <summary>An entity that is passivated between the attempts of a start still completes it.</summary>
public sealed class LocalEntityCallsPassivatedSpecs(ITestOutputHelper output) : EntityCallsKit(output)
{
    protected override EntityOptions Options =>
        EntityOptions.Default with { WorkTimeout = Interval, PassivateIdleAfter = TimeSpan.FromMilliseconds(300) };

    [Fact]
    public async Task A_start_that_gets_no_answer_is_completed_by_the_wake_after_the_entity_was_passivated()
    {
        Calls.Fail("start", upTo: 1, Break.Throw);
        await Issue("passivated");
        var entity = await EntityActor("passivated");
        Watch(entity);
        await ExpectTerminatedAsync(entity, TimeSpan.FromSeconds(15), cancellationToken: TestCancellation);

        // Nothing asks for the entity. The wake brings it back and it issues the start again.
        await AwaitCampaign<WorkflowRunning<CampaignState>>("passivated");
        await AwaitNoReminders("passivated");
        Assert.Equal(2, Calls.Count("start"));
    }
}

/// <summary>
/// The entity restarts while a call is in flight. The effect time-out is long enough that the restart comes first,
/// and the quiet window is longer than the time-out, so the call of the old incarnation has run out of time too.
/// </summary>
public sealed class LocalEntityCallsRestartSpecs(ITestOutputHelper output) : EntityCallsKit(output)
{
    protected override EntityOptions Options => EntityOptions.Default with { WorkTimeout = TimeSpan.FromSeconds(4) };

    protected override TimeSpan Quiet => TimeSpan.FromSeconds(5);

    [Fact]
    public async Task A_start_in_flight_when_the_entity_restarts_is_completed_after_recovery()
    {
        Calls.Fail("start", upTo: 1, Break.Hang);
        await Issue("crash");
        await AwaitAttempts("start", 1);

        await Crash("crash");

        await AwaitCampaign<WorkflowRunning<CampaignState>>("crash");
        await AwaitNoReminders("crash");
        await LetTimePass();
        Assert.Equal(2, Calls.Count("start"));
        Assert.Equal(1, WorkflowStarts);
    }

    [Theory]
    [InlineData("notify")]
    [InlineData("cancel")]
    public async Task A_signal_in_flight_is_retried_after_the_entity_restarts(string kind)
    {
        await Issue("crash-fact");
        await AwaitCampaign<WorkflowRunning<CampaignState>>("crash-fact");
        Calls.Fail(kind, upTo: 1, Break.Hang);
        await TellKind("crash-fact", kind);
        await AwaitAttempts(kind, 1);

        await Crash("crash-fact");

        await AwaitCampaign<WorkflowFinished<CampaignOutcome>>("crash-fact");
        await AwaitNoReminders("crash-fact");
        await LetTimePass();
        Assert.Equal(2, Calls.Count(kind));
    }

    private async Task TellKind(string bill, string kind)
    {
        if (kind == "notify") await Bill(bill).Ask(new PayBill(), AskCancellation());
        else await Bill(bill).Ask(new StopCampaign("stop"), AskCancellation());
    }
}
