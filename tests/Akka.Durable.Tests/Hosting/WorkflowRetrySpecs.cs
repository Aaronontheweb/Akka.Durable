using Xunit;

namespace Akka.Durable.Tests.Hosting;

public abstract class WorkflowRetrySpecs(ITestOutputHelper output) : WorkflowRetryKit(output)
{
    [Fact]
    public async Task Retry_backs_off_to_its_cap_and_stops_after_the_first_answer()
    {
        FailFirst(4);
        Provider.Policy = Retry.Backoff(Minute, 3 * Minute, 6);
        var run = Run("backoff");
        await run.Start(new AwaitInvoice("backoff"), AskCancellation());
        foreach (var (attempt, wait) in new[] { (1, Minute), (2, 2 * Minute), (3, 3 * Minute), (4, 3 * Minute) })
        {
            var wake = await AwaitRetry("backoff", attempt, wait);
            Assert.Equal(attempt, Provider.Attempts.Count);
            wake.Deliver(Sys);
        }
        Assert.Equal("17", await run.WaitForOutcome(AskCancellation()));
        Assert.Equal([1, 2, 3, 4, 5], Provider.Attempts.Select(delivery => delivery.Attempt));
        Assert.Single(Provider.Attempts.Select(delivery => delivery.Id).Distinct());
        Assert.Equal(WorkflowAnswerKind.Value, Assert.Single((await run.GetStatusAsync(AskCancellation())).History).AnswerKind);
    }

    [Fact]
    public async Task Exhausting_the_policy_delivers_the_last_error_once()
    {
        FailFirst(3);
        Provider.Policy = Retry.Every(Minute, 2);
        var run = Run("exhausted");
        await run.Start(new AwaitInvoice("exhausted"), AskCancellation());
        (await AwaitRetry("exhausted", 1, Minute)).Deliver(Sys);
        Assert.Equal("-1", await run.WaitForOutcome(AskCancellation()));
        var answer = Assert.Single((await run.GetStatusAsync(AskCancellation())).History);
        Assert.Equal(WorkflowAnswerKind.GaveUp, answer.AnswerKind);
        Assert.Equal("failed 2", answer.ReadAnswer());
        Assert.Equal([1, 2], Provider.Attempts.Select(delivery => delivery.Attempt));
    }

    [Fact]
    public async Task Unbounded_delivery_retries_across_restarts_until_the_call_answers()
    {
        FailFirst(3);
        Provider.Policy = Retry.UntilAcknowledged(Minute, Minute);
        var run = Run("until-acknowledged");
        await run.Start(new AwaitInvoice("until-acknowledged"), AskCancellation());
        for (var i = 1; i <= 3; i++)
        {
            var wake = await AwaitRetry("until-acknowledged", i, Minute);
            await Stop("until-acknowledged");
            wake.Deliver(Sys);
        }
        Assert.Equal("17", await run.WaitForOutcome(AskCancellation()));
        Assert.Equal([1, 2, 3, 4], Provider.Attempts.Select(delivery => delivery.Attempt));
        Assert.Single(Provider.Attempts.Select(delivery => delivery.Id).Distinct());
        Assert.Equal(WorkflowAnswerKind.Value, Assert.Single((await run.GetStatusAsync(AskCancellation())).History).AnswerKind);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_stored_retry_wakes_a_stopped_run_at_the_original_due_date_and_settles_its_wake(bool refuseRemoval)
    {
        FailFirst(1);
        if (refuseRemoval) ReminderStorage.RefuseRemovalOf = "durable-run-1";
        var run = Run("wake");
        await run.Start(new AwaitInvoice("wake"), AskCancellation());
        var wake = await AwaitRetry("wake", 1, Minute);
        await Stop("wake");
        wake.Deliver(Sys, wake.StoredFor().AddSeconds(-1));
        await run.WaitForStatusAsync(s => s.NextWake == wake.StoredFor(), AskCancellation());
        Assert.Single(Provider.Attempts);
        wake.Deliver(Sys);
        Assert.Equal("17", await run.WaitForOutcome(AskCancellation()));
        if (refuseRemoval)
        {
            Assert.Equal(1, ReminderStorage.FailedRemovals);
            var leftover = Assert.Single(await RemindersOf("wake"));
            Assert.Equal(wake.Key, leftover.Key);
            leftover.Deliver(Sys);
        }
        else Assert.Empty(await RemindersOf("wake"));

        var status = await run.GetStatusAsync(AskCancellation());
        Assert.Equal("17", status.Outcome);
        Assert.Null(status.NextWake);
        Assert.Single(status.History);
        Assert.Equal([1, 2], Provider.Attempts.Select(delivery => delivery.Attempt));
    }
}

public sealed class LocalWorkflowRetrySpecs(ITestOutputHelper output) : WorkflowRetrySpecs(output);

public sealed class ShardedWorkflowRetrySpecs(ITestOutputHelper output) : WorkflowRetrySpecs(output)
{
    protected override bool Sharded => true;
}
