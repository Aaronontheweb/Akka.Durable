// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Akka.Persistence.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class WorkflowPinSpecs
{
    [Fact]
    public async Task Entity_hosting_ignores_service_pins()
    {
        var failure = await StartupProbe.Start(services => services.AddCounterServices()
                .AddSingleton<WorkflowHistorySpecs.OriginalPrice>()
                .AddSingleton<WorkflowHistorySpecs.MovedPrice>(),
            builder => StartupProbe.HostCounter(builder, Counter.Definition));
        StartupProbe.AssertStarted(failure);
    }

    [Fact]
    public async Task Duplicate_workflow_service_pins_fail_at_startup_without_entity_registration()
    {
        using var host = new HostBuilder().ConfigureServices(services =>
        {
            services.AddSingleton<WorkflowHistorySpecs.OriginalPrice>().AddSingleton<WorkflowHistorySpecs.MovedPrice>();
            services.AddAkka("workflow-method-index", builder => builder.WithStrictInMemoryJournal()
                .WithCustomSerializer(AwaitInvoiceSerializer.CreateSerializerDetails)
                .WithDurableWorkflow(WorkflowHistorySpecs.Original.Definition));
        }).Build();

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            host.StartAsync(TestContext.Current.CancellationToken));
        Assert.Contains("Durable pin 'history.read'", error.ToString());
        Assert.Contains(nameof(WorkflowHistorySpecs.OriginalPrice.Read), error.ToString());
        Assert.Contains(nameof(WorkflowHistorySpecs.MovedPrice.Fetch), error.ToString());
    }

}
