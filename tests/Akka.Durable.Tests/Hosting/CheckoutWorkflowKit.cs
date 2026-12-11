// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using Akka.Actor;
using Akka.Cluster.Hosting;
using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures.Checkouts;
using Akka.Hosting;
using Akka.Remote.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public abstract class CheckoutWorkflowKit(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    protected virtual bool Sharded => false;
    protected override TimeSpan DefaultAskTimeout => TimeSpan.FromSeconds(25);
    protected CheckoutServices Services { get; } = new();

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services) =>
        services.AddSingleton<ICheckoutServices>(Services);

    protected virtual void ConfigureMore(AkkaConfigurationBuilder builder) { }

    protected sealed override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider)
    {
        if (Sharded)
            builder.WithRemoting("localhost", 0).WithClustering().AddStartup((system, _) =>
            {
                var cluster = Akka.Cluster.Cluster.Get(system);
                cluster.Join(cluster.SelfAddress);
            });
        builder.WithCustomSerializer(CheckoutSerializer.CreateSerializerDetails)
            .WithDurableWorkflow(Checkout.Definition, Sharded ? new ShardedHosting() : null);
        ConfigureMore(builder);
    }

    protected WorkflowRunRef<PlaceOrder, CheckoutSignal, CheckoutOutcome> CheckoutRef(string id) =>
        Checkout.Definition.Ref(Sys, new WorkflowId(id));

    protected async Task StopWorkflow(string id)
    {
        var name = Checkout.Definition.Name.Value;
        var path = Sharded ? $"/system/sharding/{name}/*/{id}" : $"/user/{LocalEntityHost.ActorName(new EntityTypeName(name))}/{id}";
        var actor = await Sys.ActorSelection(path).ResolveOne(TimeSpan.FromSeconds(5), TestCancellation);
        Watch(actor);
        actor.Tell(PoisonPill.Instance);
        await ExpectTerminatedAsync(actor, cancellationToken: TestCancellation);
    }

    protected static TaskCompletionSource<CheckoutFact> Gate() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
