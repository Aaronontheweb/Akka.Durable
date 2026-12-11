// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using Akka.Cluster.Hosting;
using Akka.Durable.TestKit;
using Akka.Hosting;
using Akka.Remote.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

using Snapshot = StateSnapshot<WorkflowRunStatus<string>>;

/// <summary>Run status subscriptions in local and sharded hosting.</summary>
public abstract class WorkflowStateSubscriptionSpecs(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    private readonly TaskCompletionSource<int> _price = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private static readonly TimeSpan Short = TimeSpan.FromMilliseconds(400);
    protected abstract bool Sharded { get; }
    protected override TimeSpan DefaultAskTimeout => TimeSpan.FromSeconds(30);

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services) =>
        services.AddSingleton<IAwaitPrice>(new AwaitPriceService(_price.Task));

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider)
    {
        if (Sharded)
            builder.WithRemoting("localhost", 0).WithClustering().AddStartup((system, _) =>
            {
                var cluster = Akka.Cluster.Cluster.Get(system);
                cluster.Join(cluster.SelfAddress);
            });
        builder.WithCustomSerializer(AwaitInvoiceSerializer.CreateSerializerDetails)
            .WithDurableWorkflow(AwaitPriceV1.Definition, Sharded ? new ShardedHosting() : null);
    }

    private WorkflowRunRef<AwaitInvoice, AwaitInvoiceSignal, string> Run(string id) =>
        AwaitPriceV1.Definition.Ref(Sys, new WorkflowId(id));

    private Task StillWaiting(Task task) =>
        Assert.ThrowsAsync<TimeoutException>(() => task.WaitAsync(Short, TestCancellation));

    [Fact]
    public async Task WatchStatusAsync_gives_not_started_then_each_step_then_the_outcome_and_ends()
    {
        var run = Run("w1");
        await using var reader = StreamReader<Snapshot>.Open(run.WatchStatusAsync, TestCancellation);
        var read = new List<Snapshot>();
        var first = await reader.NextAsync();
        read.Add(first);
        Assert.Equal(WorkflowRunState.NotStarted, first.State.State);
        Assert.Equal(0, first.SequenceNr);

        Assert.IsType<Started>((await run.Start(new AwaitInvoice("w1"), AskCancellation())).Value);
        read.AddRange(await reader.ReadUntilAsync(s => s.State.PendingCall is not null));
        Assert.Equal(1, read[^1].State.Step);

        _price.SetResult(100);
        read.AddRange(await reader.ReadUntilAsync(s => s.State.Step == 2));
        Assert.Equal(100, Assert.Single(read[^1].State.History).ReadAnswer());

        await run.Signal(new AwaitVoid("cancelled", "operator"), "cancel", AskCancellation());
        read.AddRange(await reader.ReadUntilAsync(s => s.State.State == WorkflowRunState.Finished));
        await reader.ExpectEndAsync();

        Assert.Equal("100/cancelled/operator", read[^1].State.Outcome);
        Assert.Equal(read.Select(s => s.SequenceNr).Order(), read.Select(s => s.SequenceNr));
        var latest = await run.WaitForStatusAsync(s => s.State == WorkflowRunState.Finished, AskCancellation());
        Assert.Equal(read[^1].SequenceNr, latest.SequenceNr);
        Assert.Equal(read[^1].State.History.AsEnumerable(), latest.State.History);
        Assert.Equal(read[^1].State.Outcome, latest.State.Outcome);
    }

    [Fact]
    public async Task WatchStatusAsync_of_a_finished_workflow_gives_the_outcome_and_ends()
    {
        var run = Run("w2");
        await Finish(run);
        await using var reader = StreamReader<Snapshot>.Open(run.WatchStatusAsync, TestCancellation);
        Assert.Equal("100/cancelled/operator", (await reader.NextAsync()).State.Outcome);
        await reader.ExpectEndAsync();
    }

    [Fact]
    public async Task WaitForOutcome_returns_the_outcome_of_a_workflow_that_finishes_later()
    {
        var run = Run("w3");
        await run.Start(new AwaitInvoice("w3"), AskCancellation());
        var wait = run.WaitForOutcome(AskCancellation());
        await StillWaiting(wait);
        await run.Signal(new AwaitVoid("cancelled", "operator"), "cancel", AskCancellation());
        _price.SetResult(100);
        Assert.Equal("100/cancelled/operator", await wait);
    }

    [Fact]
    public async Task WaitForOutcome_returns_the_outcome_of_a_workflow_that_is_already_finished()
    {
        var run = Run("w4");
        await Finish(run);
        Assert.Equal("100/cancelled/operator", await run.WaitForOutcome(AskCancellation()));
    }

    [Fact]
    public async Task WaitForOutcome_on_an_unstarted_workflow_waits_for_cancellation()
    {
        var run = Run("never");
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestCancellation);
        var wait = run.WaitForOutcome(cts.Token);
        await StillWaiting(wait);
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => wait);
    }

    [Fact]
    public async Task WaitForOutcome_throws_OperationCanceledException_when_its_token_fires()
    {
        var run = Run("w5");
        await run.Start(new AwaitInvoice("w5"), AskCancellation());
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestCancellation);
        var wait = run.WaitForOutcome(cts.Token);
        await StillWaiting(wait);
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => wait);
    }

    [Fact]
    public async Task WaitForStatusAsync_returns_the_first_status_that_satisfies_the_predicate()
    {
        var run = Run("w6");
        var wait = run.WaitForStatusAsync(status => status.Step == 2, AskCancellation());
        await run.Start(new AwaitInvoice("w6"), AskCancellation());
        _price.SetResult(100);
        var found = await wait;
        Assert.Equal("Wait", found.State.Operation?.Kind);
        Assert.Equal(100, Assert.Single(found.State.History).ReadAnswer());
        Assert.Equal(found.SequenceNr, (await run.WaitForStatusAsync(status => status.Step == 2, AskCancellation())).SequenceNr);
    }

    [Fact]
    public async Task WaitForStatusAsync_returns_at_once_when_the_workflow_already_satisfies_the_predicate()
    {
        var found = await Run("w7").WaitForStatusAsync(status => status.State == WorkflowRunState.NotStarted, AskCancellation());
        Assert.Equal(WorkflowRunState.NotStarted, found.State.State);
        Assert.Equal(0, found.SequenceNr);
    }

    private async Task Finish(WorkflowRunRef<AwaitInvoice, AwaitInvoiceSignal, string> run)
    {
        await run.Start(new AwaitInvoice(run.Id.Value), AskCancellation());
        await run.Signal(new AwaitVoid("cancelled", "operator"), "cancel", AskCancellation());
        _price.SetResult(100);
        await run.WaitForOutcome(AskCancellation());
    }
}

public sealed class LocalWorkflowStateSubscriptionSpecs(ITestOutputHelper output) : WorkflowStateSubscriptionSpecs(output)
{
    protected override bool Sharded => false;
}

public sealed class ShardedWorkflowStateSubscriptionSpecs(ITestOutputHelper output) : WorkflowStateSubscriptionSpecs(output)
{
    protected override bool Sharded => true;
}
