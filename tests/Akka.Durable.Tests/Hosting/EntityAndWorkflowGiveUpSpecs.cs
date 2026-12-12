using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Akka.Durable.Tests.Fixtures.Checkouts;
using Akka.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class EntityAndWorkflowGiveUpSpecs
{
    [Fact]
    public void The_entity_decider_can_drive_its_named_give_up()
    {
        var request = new IncrementViaService(3, false);
        DeciderScenario.For(Counter.Definition)
            .Given(new ServiceIncrementStarted(request))
            .WhenWorkGaveUp(Counter.Compute(request))
            .ThenPersisted(new GaveUpNoted("compute:gave up", EndsServiceIncrement: true));
    }
}

public sealed class HostedEntityAndWorkflowGiveUpSpecs(ITestOutputHelper output) : CheckoutWorkflowKit(output)
{
    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services)
    {
        base.ConfigureTestServices(context, services);
        services.AddSingleton<EffectRecorder>().AddSingleton<Gate>().AddScoped<ScopedRecorder>().AddCounterServices();
    }

    protected override void ConfigureMore(AkkaConfigurationBuilder builder) =>
        builder.WithCustomSerializer(CounterSerializer.CreateSerializerDetails).WithDurableEntity(Counter.Definition);

    [Fact]
    public async Task The_entity_continuation_and_the_workflow_each_handle_their_own_exhausted_call()
    {
        var entity = DurableEntityRef<CounterCommand, CounterState, CounterEvent>("e1");
        await entity.Ask(new ExplodeLater(), AskCancellation());
        await AwaitAssertAsync(async () => Assert.Equal("explode:gave up", (await entity.GetStateAsync(AskCancellation())).State.LastGaveUp),
            cancellationToken: TestCancellation);
        Assert.Empty(await PendingWork<CounterCommand>("e1"));
        Services.ReserveAnswer = _ => Task.FromException<CheckoutFact>(new InvalidOperationException("offline"));
        var checkout = CheckoutRef("w1");
        await checkout.Start(new PlaceOrder("w1", 100), AskCancellation());
        var waiting = await checkout.WaitForStatusAsync(s => s.Step.Value is NeedsOperator, AskCancellation());
        Assert.Equal("offline", Assert.IsType<NeedsOperator>(waiting.State.Step.Value).Error);
        await AwaitAssertAsync(() => Assert.Equal(["reserve", "ticket"], Services.Issued.Select(call => call.Operation)),
            cancellationToken: TestCancellation);
        await checkout.Signal(new OperatorSaidAbandon(), "abandon", AskCancellation());
        Assert.Equal(new OrderFailed("reservation failed"), (await checkout.WaitForOutcome(AskCancellation())).Value);
    }
}
