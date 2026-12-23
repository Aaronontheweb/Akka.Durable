using System.Collections.Concurrent;
using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Akka.Durable.Tests.Fixtures.Campaigns;
using Akka.Durable.Tests.Hosting.Ownership;
using Akka.Actor;
using Akka.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

/// <summary>What the handler of a stock reservation could read as its request id.</summary>
public sealed class RequestSightings
{
    public ConcurrentQueue<string?> Seen { get; } = new();
}

/// <summary>
/// An effect handler that talks to another entity through a plain <see cref="IEntityRefs{TCommand}"/>. It has no
/// header code: the headers come from the propagator, which the library restores before the handler runs.
/// </summary>
public sealed class ReserveThroughShipmentHandler(IEntityRefs<ShipmentCommand> shipments, RequestSightings sightings)
    : IStockService
{
    public async Task<StockReserved> Send(
        StockReservation effect, CancellationToken cancellationToken)
    {
        sightings.Seen.Enqueue(RequestIdPropagator.Current);
        await shipments.Get(new EntityId(effect.Order)).Ask(new CreateShipment(), cancellationToken);
        return new StockReserved();
    }
}

/// <summary>Orders and shipments, hosted in this process, with messages serialized as if they crossed the network.</summary>
public sealed class HeaderHostingSpecs(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    protected override bool VerifyMessageSerialization => true;

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services) => services
        .AddSingleton<Observations>()
        .AddSingleton<RequestSightings>()
        .AddSingleton<HandlerCalls>()
        .AddDurableObserver<RecordingObserver>()
        .AddDurableHeaderPropagator<RequestIdPropagator>()
        .AddScoped<IStockService, ReserveThroughShipmentHandler>()
        .AddScoped<BuyerNoticeService>()
        .AddScoped<CarrierBookingService>()
        .AddScoped<DispatchNoticeService>();

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider) => builder
        .WithCustomSerializer(OrderSerializer.CreateSerializerDetails)
        .WithCustomSerializer(ShipmentSerializer.CreateSerializerDetails)
        .WithDurableEntity(Orders.Definition)
        .WithDurableEntity(Shipments.Definition);

    private Observations Seen => Host.Services.GetRequiredService<Observations>();

    private RequestIdPropagator Propagator =>
        Host.Services.GetServices<IHeaderPropagator>().OfType<RequestIdPropagator>().Single();

    [Fact]
    public async Task Headers_injected_at_a_send_reach_the_entity_and_ride_through_an_effect_to_a_second_entity()
    {
        var orders = DurableEntityRef<OrderCommand, OrderState, OrderEvent>("o-1");

        // Injected from outside, at an Ask and at a Tell. Then nothing is left in this flow but the stored headers.
        RequestIdPropagator.Current = "req-h";
        await orders.Ask(new OpenOrder(), AskCancellation());
        orders.Tell(new ReserveStock());
        RequestIdPropagator.Current = null;

        await orders.WaitForStateAsync(state => state.Reserved == 1, AskCancellation());

        var events = Seen.Events;
        var ordersEvents = events.Where(e => e.EntityType == Orders.Definition.TypeName).ToArray();
        Assert.Equal(["OrderOpened", "StockRequested", "StockConfirmed"], ordersEvents.Select(e => e.Event.GetType().Name));
        Assert.All(ordersEvents, e => HeaderAssert.Request("req-h", e.Headers)); // the last is decided on the answer

        // The handler had them restored, and its own call to the second entity picked them up again.
        var shipment = Assert.Single(events, e => e.EntityType == Shipments.Definition.TypeName);
        Assert.IsType<ShipmentCreated>(shipment.Event);
        HeaderAssert.Request("req-h", shipment.Headers);
        Assert.Equal(["req-h"], Host.Services.GetRequiredService<RequestSightings>().Seen);
        HeaderAssert.Request("req-h", Assert.Single(Propagator.Restored));
        Assert.All(Seen.Work, e => HeaderAssert.Request("req-h", e.Headers));
        await AwaitAssertAsync(() => Assert.Equal(0, Propagator.Open), cancellationToken: TestCancellation);
    }

    [Fact]
    public async Task A_ref_from_the_definition_carries_headers_like_an_injected_ref()
    {
        var order = Orders.Definition.Ref(Sys, new EntityId("o-ref"));

        RequestIdPropagator.Current = "req-ref";
        await order.Ask(new OpenOrder(), AskCancellation());
        RequestIdPropagator.Current = null;

        var opened = Assert.Single(Seen.Events, e => e.EntityType == Orders.Definition.TypeName);
        Assert.IsType<OrderOpened>(opened.Event);
        HeaderAssert.Request("req-ref", opened.Headers);
        Assert.Equal(1, (await order.GetStateAsync(AskCancellation())).SequenceNr);
    }
}

/// <summary>
/// The billing entity starts its campaign workflow with a recorded call. The call is delivered later, by the library,
/// so it must keep the headers of the decision that issued it.
/// </summary>
public sealed class HeaderEntityCallsSpecs(ITestOutputHelper output) : EntityCallsKit(output)
{
    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services)
    {
        base.ConfigureTestServices(context, services);
        services.AddDurableHeaderPropagator<RequestIdPropagator>();
    }

    [Fact]
    public async Task A_recorded_call_to_a_workflow_keeps_the_headers_of_the_decision_that_issued_it()
    {
        RequestIdPropagator.Current = "req-b";
        await Issue("h1");
        RequestIdPropagator.Current = null;

        await AwaitCampaign("h1", WorkflowRunState.Running);

        var seen = Host.Services.GetRequiredService<Observations>();
        var started = Assert.Single(seen.Work, e => e.Stage == WorkStage.Issued);
        Assert.IsType<StoredStart>(started.Work);
        HeaderAssert.Is(RequestIdPropagator.Key, "req-b", started.Headers);

        // The library delivered the call with them restored, so the workflow's start carries them too.
        var campaign = Assert.Single(seen.Events, e => e.EntityType.Value == CampaignDelivery.BehindTransport.Name.Value && e.Event is StepMoved);
        Assert.IsType<StepMoved>(campaign.Event);
        HeaderAssert.Is(RequestIdPropagator.Key, "req-b", campaign.Headers);
    }
}

/// <summary>
/// An entity that drives another through <c>Send</c>. The library sends the command itself, so it passes on the headers
/// of the command being handled. The reply carries nothing back over the wire, but the entity remembers its own headers,
/// so the decision on the reply keeps them.
/// </summary>
public sealed class HeaderSendSpecs(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    protected override bool VerifyMessageSerialization => true;

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services)
    {
        services.AddSingleton<EffectRecorder>();
        services.AddSingleton<Gate>();
        services.AddScoped<ScopedRecorder>();
        services.AddCounterServices();
        services.AddSingleton<Observations>()
            .AddDurableObserver<RecordingObserver>()
            .AddDurableHeaderPropagator<RequestIdPropagator>();
    }

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider) =>
        builder
            .WithCustomSerializer(CounterSerializer.CreateSerializerDetails)
            .WithCustomSerializer(TallySerializer.CreateSerializerDetails)
            .WithDurableEntity(Counter.Definition)
            .WithDurableEntity(Tally.Definition);

    [Fact]
    public async Task A_Send_from_a_decision_passes_on_its_headers_and_the_decision_on_its_reply_keeps_them()
    {
        RequestIdPropagator.Current = "req-s";
        var done = await EntityRef<TallyCommand>("t").Ask(new StartTally("c", 3), AskCancellation());

        Assert.Equal(3, done.Count);
        var events = Host.Services.GetRequiredService<Observations>().Events;

        // The counter got the increment with the headers of the command that the tally was handling.
        var counted = Assert.Single(events, e => e.EntityType == Counter.TypeName);
        HeaderAssert.Is(RequestIdPropagator.Key, "req-s", counted.Headers);

        // The tally decided its start with them. Its end is decided on the counter's reply, which carried none over the
        // wire, and keeps the headers of the decision that issued the Send, so the chain goes on.
        var tally = events.Where(e => e.EntityType == Tally.TypeName).ToArray();
        Assert.Equal(["TallyStarted", "TallyFinished"], tally.Select(e => e.Event.GetType().Name));
        HeaderAssert.Is(RequestIdPropagator.Key, "req-s", tally[0].Headers);
        HeaderAssert.Is(RequestIdPropagator.Key, "req-s", tally[1].Headers);
    }
}
