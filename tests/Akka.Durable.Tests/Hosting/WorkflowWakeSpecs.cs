using Xunit;

namespace Akka.Durable.Tests.Hosting;

public abstract class WorkflowWakeSpecs(ITestOutputHelper output) : WorkflowRetryKit(output)
{
    [Fact]
    public async Task An_unanswered_attempt_is_redelivered_under_the_original_identity_when_a_reminder_activates_it()
    {
        var blocked = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        Provider.Answer = (_, ct) => Provider.Attempts.Count == 1 ? blocked.Task.WaitAsync(ct) : Task.FromResult(17);
        var run = Run("interrupted");
        await run.Start(new AwaitInvoice("interrupted"), AskCancellation());
        await AwaitAssertAsync(() => Assert.Single(Provider.Attempts), cancellationToken: TestCancellation);
        var wake = Assert.Single(await RemindersOf("interrupted"));
        await Stop("interrupted");
        wake.Deliver(Sys);
        Assert.Equal("17", await run.WaitForOutcome(AskCancellation()));
        Assert.Equal(2, Provider.Attempts.Count);
        Assert.Single(Provider.Attempts.Distinct());
    }

    [Fact]
    public async Task A_refused_reminder_nacks_the_start_before_the_service_runs()
    {
        ReminderStorage.Failing = true;
        var run = Run("no-wake");
        await Assert.ThrowsAnyAsync<Exception>(() => run.Start(new AwaitInvoice("no-wake"), AskCancellation()));
        Assert.Empty(Provider.Attempts);
        Assert.Empty(await RemindersOf("no-wake"));
        var parked = await run.GetStatusAsync(AskCancellation());
        Assert.Equal(WorkflowRunState.Parked, parked.State);
        Assert.Empty(parked.History);
        Assert.Equal(1, ReminderStorage.FailedWrites);
    }

    [Fact]
    public async Task A_failed_start_write_stores_no_wake_and_dispatches_no_call()
    {
        var run = Run("journal-down");
        await WithJournalWrite(write => write.Fail(), async () =>
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                run.Start(new AwaitInvoice("journal-down"), AskCancellation(TimeSpan.FromSeconds(1))));
        });

        Assert.Empty(Provider.Attempts);
        Assert.Empty(await RemindersOf("journal-down"));
        Assert.Empty(await JournalOf("journal-down"));
        Assert.Equal(WorkflowRunState.NotStarted, (await run.GetStatusAsync(AskCancellation())).State);
        Assert.IsType<Started>((await run.Start(new AwaitInvoice("journal-down"), AskCancellation())).Value);
        Assert.Equal("17", await run.WaitForOutcome(AskCancellation()));
        Assert.Single(Provider.Attempts);
    }

    [Fact]
    public async Task The_wake_is_stored_before_the_provider_runs_and_before_start_returns()
    {
        var storedAtDispatch = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        Provider.Answer = (_, _) =>
        {
            storedAtDispatch.TrySetResult(ReminderStorage.Writes("before"));
            return Task.FromResult(17);
        };
        var run = Run("before");
        await run.Start(new AwaitInvoice("before"), AskCancellation());
        Assert.Equal(1, await storedAtDispatch.Task.WaitAsync(AskCancellation()));
        Assert.Equal("17", await run.WaitForOutcome(AskCancellation()));
        Assert.Empty(await RemindersOf("before"));
    }
}

public sealed class LocalWorkflowWakeSpecs(ITestOutputHelper output) : WorkflowWakeSpecs(output);

public sealed class ShardedWorkflowWakeSpecs(ITestOutputHelper output) : WorkflowWakeSpecs(output)
{
    protected override bool Sharded => true;
}
