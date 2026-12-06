using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class WorkflowGiveUpSpecs(ITestOutputHelper output) : WorkflowRetryKit(output)
{
    protected override TimeSpan WorkTimeout => TimeSpan.FromMilliseconds(400);

    [Fact]
    public async Task A_call_that_times_out_uses_its_give_up_answer()
    {
        Provider.Policy = Retry.Once;
        var blocked = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        Provider.Answer = (_, ct) => blocked.Task.WaitAsync(ct);
        var run = Run("timeout");
        await run.Start(new AwaitInvoice("timeout"), AskCancellation());
        Assert.Equal("-1", await run.WaitForOutcome(AskCancellation()));
        Assert.Single(Provider.Attempts);
        Assert.Equal(WorkflowAnswerKind.GaveUp, Assert.Single((await run.GetStatusAsync(AskCancellation())).History).AnswerKind);
    }
}
