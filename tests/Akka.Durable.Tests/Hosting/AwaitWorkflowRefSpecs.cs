using Akka.Durable.TestKit;
using Akka.Durable.Tests.Docs.ChildWorkflows;
using Akka.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class AwaitWorkflowRefSpecs(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    private static readonly WorkflowId Id = new("stock-ref-test");
    private static readonly AwaitWorkflow<CheckStock, AwaitingCount, StockFact, StockOutcome> Hosted = StockWorkflow();

    private static AwaitWorkflow<CheckStock, AwaitingCount, StockFact, StockOutcome> StockWorkflow() => new(
        new WorkflowTypeName("await-stock-check"), _ => new AwaitingCount(), async (_, flow) =>
        {
            return (await flow.Receive()) switch
            {
                StockCounted count when count.Units >= flow.Input.Units => flow.Finish(new StockAvailable()),
                StockCounted count => flow.Finish(new StockShort(flow.Input.Units - count.Units)),
                StopStockCheck => flow.Finish(new StockCheckCancelled()),
            };
        }, _ => new StopStockCheck(), onSignal: (_, _, _) => new StayTransition());

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider) => builder
        .WithCustomSerializer(StockCheckSampleSerializer.CreateSerializerDetails)
        .WithDurableWorkflow(Hosted);

    [Fact]
    public async Task A_compatible_definition_reads_the_hosted_checkpoint_and_accepts_its_signals()
    {
        var reference = StockWorkflow().Get(Host.Services, Id);
        var cancellation = AskCancellation();
        await using var watch = reference.WatchStateAsync(cancellation).GetAsyncEnumerator(cancellation);
        Assert.True(await watch.MoveNextAsync());
        Assert.IsType<WorkflowNotStarted>(watch.Current.State.Value);

        Assert.IsType<Started>((await reference.Start(new CheckStock(5), AskCancellation())).Value);
        var running = await reference.WaitForStateAsync(
            status => status.Value is WorkflowRunning<AwaitingCount>, AskCancellation());
        Assert.Equal(new AwaitingCount(), Assert.IsType<WorkflowRunning<AwaitingCount>>(running.State.Value).State);
        Assert.True(await watch.MoveNextAsync());
        Assert.Equal(running, watch.Current);

        Assert.IsType<Delivered>((await reference.Notify(new StockCounted(3), AskCancellation())).Value);
        Assert.Equal(new StockShort(2), (await reference.WaitForOutcome(AskCancellation())).Value);
        while (await watch.MoveNextAsync())
        {
            if (watch.Current.State.Value is WorkflowFinished<StockOutcome> finished)
            {
                Assert.Equal(new StockShort(2), finished.Outcome.Value);
                return;
            }
        }

        Assert.Fail("The state stream ended without the finished outcome.");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_unhosted_definition_cannot_send_a_signal_to_the_hosted_workflow(bool differentOutcomeType)
    {
        var reference = Hosted.Get(Host.Services, Id);
        await reference.Start(new CheckStock(5), AskCancellation());
        var before = await reference.GetStateAsync(AskCancellation());

        var failure = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            // Only the second definition's transport types match the actor that is hosted.
            if (differentOutcomeType)
                await Unhosted(new ShipmentDecision(false)).Get(Host.Services, Id).Notify(new StockCounted(5), AskCancellation());
            else
                await Unhosted((StockOutcome)new StockAvailable()).Get(Host.Services, Id).Notify(new StockCounted(5), AskCancellation());
        });

        Assert.Contains("[unhosted-stock-check]", failure.Message);
        Assert.Contains("WithDurableWorkflow", failure.Message);
        if (!differentOutcomeType)
            Assert.Contains("[await-stock-check]", failure.Message);
        Assert.Equal(before, await reference.GetStateAsync(AskCancellation()));

        Assert.IsType<Delivered>((await reference.Notify(new StockCounted(1), AskCancellation())).Value);
        Assert.Equal(new StockShort(4), (await reference.WaitForOutcome(AskCancellation())).Value);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_same_name_definition_with_a_different_domain_type_cannot_get_a_ref(bool differentSignal)
    {
        var reference = Hosted.Get(Host.Services, Id);
        await reference.Start(new CheckStock(5), AskCancellation());
        var before = await reference.GetStateAsync(AskCancellation());

        var failure = Assert.Throws<InvalidOperationException>(() =>
        {
            if (differentSignal)
                Incompatible(new AwaitingCount(), new StockCounted(5)).Get(Host.Services, Id);
            else
                Incompatible(new StockShort(0), (StockFact)new StockCounted(5)).Get(Host.Services, Id);
        });

        Assert.Contains("[await-stock-check]", failure.Message);
        Assert.Contains(typeof(AwaitingCount).FullName!, failure.Message);
        Assert.Contains(typeof(StockFact).FullName!, failure.Message);
        Assert.Contains(differentSignal ? typeof(StockCounted).FullName! : typeof(StockShort).FullName!, failure.Message);
        Assert.Equal(before, await reference.GetStateAsync(AskCancellation()));
    }

    private static AwaitWorkflow<CheckStock, TState, TSignal, StockOutcome> Incompatible<TState, TSignal>(
        TState checkpoint, TSignal signal)
        where TState : notnull
        where TSignal : notnull => new(
        Hosted.Definition.TypeName, _ => checkpoint, async (_, flow) =>
        {
            await flow.Receive();
            return flow.Finish(new StockAvailable());
        }, _ => signal, onSignal: (_, _, _) => new StayTransition());

    private static AwaitWorkflow<CheckStock, StockShort, StockCounted, TOutcome> Unhosted<TOutcome>(TOutcome outcome)
        where TOutcome : notnull => new(new WorkflowTypeName("unhosted-stock-check"), _ => new StockShort(0),
        async (_, flow) =>
        {
            await flow.Receive();
            return flow.Finish(outcome);
        }, _ => new StockCounted(0), onSignal: (_, _, _) => new StayTransition());
}
