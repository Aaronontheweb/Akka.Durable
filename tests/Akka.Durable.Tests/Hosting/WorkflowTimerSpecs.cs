using Akka.Durable.Tests.Fixtures.Campaigns;
using Akka.Reminders;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public abstract class WorkflowTimerSpecs(ITestOutputHelper output) : CampaignWorkflowKit(output)
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_stored_deadline_answers_the_wait_once_even_after_the_actor_stops(bool stopBeforeWake)
    {
        var due = DateTimeOffset.UtcNow.AddHours(1);
        var run = CampaignRef("due");
        await run.Start(InvoiceDue("due", due), AskCancellation());
        var stored = Assert.Single(await RemindersOf("due"));
        stored.IsWakeFor(due);
        if (stopBeforeWake) await StopWorkflow("due");

        stored.Deliver(Sys);
        Assert.IsType<SentToCollections>((await run.WaitForOutcome(AskCancellation())).Value);
        Assert.Empty(await RemindersOf("due"));
        stored.Deliver(Sys);
        var answer = Assert.Single((await run.GetStatusAsync(AskCancellation())).History);
        Assert.Equal(WorkflowAnswerKind.Deadline, answer.AnswerKind);
        Assert.Equal(due, answer.At);
    }

    [Fact]
    public async Task A_signal_can_win_and_a_late_wake_cannot_change_the_outcome()
    {
        var run = CampaignRef("paid");
        await run.Start(InvoiceDue("paid", DateTimeOffset.UtcNow.AddHours(1)), AskCancellation());
        var timer = Assert.Single(await RemindersOf("paid"));
        await run.Signal(new Paid(), "paid", AskCancellation());
        Assert.IsType<PaidInFull>((await run.WaitForOutcome(AskCancellation())).Value);
        Assert.Empty(await RemindersOf("paid"));
        timer.Deliver(Sys);
        var status = await run.GetStatusAsync(AskCancellation());
        Assert.IsType<PaidInFull>(status.Outcome.Value);
        Assert.Equal(WorkflowAnswerKind.Signal, Assert.Single(status.History).AnswerKind);
    }

    [Fact]
    public async Task Activating_a_run_recreates_a_missing_reminder_from_the_wait()
    {
        var due = DateTimeOffset.UtcNow.AddHours(1);
        var run = CampaignRef("missing-reminder");
        await run.Start(InvoiceDue("missing-reminder", due), AskCancellation());
        var stored = Assert.Single(await RemindersOf("missing-reminder"));
        await StopWorkflow("missing-reminder");
        await ReminderStorage.CancelReminderAsync(stored.Entity, stored.Key, TestCancellation);
        Assert.Empty(await RemindersOf("missing-reminder"));

        await run.WaitForStatusAsync(status => status.NextWake == due, AskCancellation());
        var recovered = Assert.Single(await RemindersOf("missing-reminder"));
        Assert.Equal(stored.Key, recovered.Key);
        recovered.IsWakeFor(due);
        Assert.Empty((await run.GetStatusAsync(AskCancellation())).History);
    }

    [Fact]
    public async Task A_wake_for_an_earlier_time_cannot_answer_the_wait()
    {
        var run = CampaignRef("early");
        var due = DateTimeOffset.UtcNow.AddHours(1);
        await run.Start(InvoiceDue("early", due), AskCancellation());
        var stored = Assert.Single(await RemindersOf("early"));
        stored.Deliver(Sys, asIfStoredFor: due.AddSeconds(-1));
        var current = await run.GetStatusAsync(AskCancellation());
        Assert.Equal(WorkflowRunState.Running, current.State);
        Assert.Empty(current.History);
        stored.Deliver(Sys);
        Assert.IsType<SentToCollections>((await run.WaitForOutcome(AskCancellation())).Value);
    }
}

public sealed class LocalWorkflowTimerSpecs(ITestOutputHelper output) : WorkflowTimerSpecs(output);
public sealed class ShardedWorkflowTimerSpecs(ITestOutputHelper output) : WorkflowTimerSpecs(output)
{
    protected override bool Sharded => true;
}
