// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class WorkflowObserverSpecs(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services) =>
        services.AddSingleton<IAwaitPrice>(new AwaitPriceService(Task.FromResult(42)))
            .AddSingleton<Observations>().AddDurableObserver<RecordingObserver>();

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider) =>
        builder.WithCustomSerializer(AwaitInvoiceSerializer.CreateSerializerDetails).WithDurableWorkflow(AwaitPriceV1.Definition);

    [Fact]
    public async Task A_workflow_run_is_observed_in_journal_order_and_the_wake_is_not_a_journal_event()
    {
        var run = AwaitPriceV1.Definition.Ref(Sys, new WorkflowId("observed"));
        await run.Start(new AwaitInvoice("observed"), AskCancellation());
        await run.Signal(new AwaitVoid("closed", "billing"), "close", AskCancellation());
        Assert.Equal("42/closed/billing", await run.WaitForOutcome(AskCancellation()));

        var log = Host.Services.GetRequiredService<Observations>();
        var events = log.Events;
        Assert.All(events, e => Assert.Equal(new EntityId("observed"), e.EntityId));
        Assert.All(events, e => Assert.Equal(AwaitPriceV1.Definition.Name.Value, e.EntityType.Value));
        Assert.Equal(events.Select(e => e.SequenceNr).Order(), events.Select(e => e.SequenceNr));
        Assert.Equal(events.Length, events.Select(e => e.SequenceNr).Distinct().Count());
        Assert.IsType<RunStarted>(events[0].Event);
        Assert.Equal(new AwaitInvoice("observed"), events[0].Command);
        Assert.Equal(2, events.Count(e => e.Event is StoredWorkflowStep));
        Assert.IsType<RunFinished>(events[^1].Event);
        Assert.Empty(log.Work);
        Assert.Empty(log.Timers);
        Assert.DoesNotContain(events, e => e.Event is RunWake);
    }
}
