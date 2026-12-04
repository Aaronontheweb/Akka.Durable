using Xunit;

namespace Akka.Durable.Tests;

public class TemporaryWorkflowSpecs
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);
    private static CancellationToken TestCancellation => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Signals_buffer_during_other_work_and_are_read_in_order()
    {
        var previewReady = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var run = TemporaryWorkflow.Start<Selection, string>(async workflow =>
        {
            await previewReady.Task.WaitAsync(workflow.CancellationToken);
            var first = await workflow.ReceiveAsync();
            var second = await workflow.ReceiveAsync();
            return $"{first.Value}, {second.Value}";
        }, TestCancellation, signalCapacity: 2);

        Assert.True(run.TrySignal(new Selection("summary")));
        Assert.True(run.TrySignal(new Selection("details")));
        Assert.False(run.TrySignal(new Selection("rejected")));
        previewReady.SetResult();

        Assert.Equal("summary, details", await run.Completion.WaitAsync(Timeout, TestCancellation));
        Assert.False(run.TrySignal(new Selection("late")));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_run_closes_its_inbox_when_the_body_returns_or_throws(bool fault)
    {
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var error = new InvalidOperationException("Preview failed");
        var run = TemporaryWorkflow.Start<Selection, string>(async workflow =>
        {
            await finish.Task.WaitAsync(workflow.CancellationToken);
            if (fault)
                throw error;

            return "done";
        }, TestCancellation);

        Assert.True(run.TrySignal(new Selection("unread")));
        finish.SetResult();

        var completion = run.Completion.WaitAsync(Timeout, TestCancellation);
        if (fault)
            Assert.Same(error, await Assert.ThrowsAsync<InvalidOperationException>(() => completion));
        else
            Assert.Equal("done", await completion);
        Assert.False(run.TrySignal(new Selection("late")));
    }

    [Fact]
    public async Task Host_shutdown_cancels_a_pending_receive_and_a_new_run_starts_with_an_empty_inbox()
    {
        using var stopping = new CancellationTokenSource();
        var oldRun = TemporaryWorkflow.Start<Selection, string>(
            async workflow => (await workflow.ReceiveAsync()).Value, stopping.Token);

        stopping.Cancel();

        var canceled = await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => oldRun.Completion.WaitAsync(Timeout, TestCancellation));
        Assert.Equal(stopping.Token, canceled.CancellationToken);
        Assert.False(oldRun.TrySignal(new Selection("old")));

        var newRun = TemporaryWorkflow.Start<Selection, string>(
            async workflow => (await workflow.ReceiveAsync()).Value, TestCancellation);
        Assert.False(newRun.Completion.IsCompleted);
        Assert.True(newRun.TrySignal(new Selection("new")));
        Assert.Equal("new", await newRun.Completion.WaitAsync(Timeout, TestCancellation));
    }

    [Fact]
    public async Task Cancellation_closes_admission_while_the_body_unwinds()
    {
        using var stopping = new CancellationTokenSource();
        var unwind = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var run = TemporaryWorkflow.Start<Selection, string>(async _ =>
        {
            await unwind.Task;
            return "done";
        }, stopping.Token);

        Assert.True(run.TrySignal(new Selection("unread")));
        stopping.Cancel();

        Assert.False(run.TrySignal(new Selection("late")));
        Assert.False(run.Completion.IsCompleted);
        unwind.SetResult();
        var canceled = await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => run.Completion.WaitAsync(Timeout, TestCancellation));
        Assert.Equal(stopping.Token, canceled.CancellationToken);
    }

    private sealed record Selection(string Value);
}
