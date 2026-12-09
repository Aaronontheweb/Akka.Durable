using Akka.Durable;
using Akka.Durable.TestKit;
using Akka.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace FirstEntity.Tests;

public sealed class ShipmentHostedTests(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    private readonly ControlledCourier _courier = new();
    private readonly RecordingNotifier _notifier = new();

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services)
    {
        services.AddSingleton<ICourier>(_courier);
        services.AddSingleton<INotifier>(_notifier);
    }

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider) =>
        builder.WithCustomSerializer(ShipmentSerializer.CreateSerializerDetails)
            .WithDurableEntity(Shipment.Definition);

    [Fact]
    public async Task A_second_request_does_not_book_twice()
    {
        var shipment = EntityRef<ShipmentCommand>("shipment-42");
        var request = new BookShipment("Oslo");
        var ct = AskCancellation();

        var first = shipment.Ask(request, ct);
        await _courier.Started.Task.WaitAsync(ct);

        Assert.Equal(new BookingReply(Error: "Booking is in progress"), await shipment.Ask(request, ct));
        Assert.Equal(1, _courier.Calls);

        _courier.Tracking.SetResult("TRK-1");
        Assert.Equal(new BookingReply("TRK-1"), await first);
        Assert.Equal(new NotifyBooking("Oslo", "TRK-1"), await _notifier.Notification.Task.WaitAsync(ct));
        Assert.Equal(1, _courier.Calls);
    }

    [Fact]
    public async Task Clearing_a_booking_takes_a_tell_and_clears_the_tracking_number()
    {
        _courier.Tracking.SetResult("TRK-1");
        var shipment = DurableEntityRef<ShipmentCommand, ShipmentState, ShipmentEvent>("shipment-clear");
        var ct = AskCancellation();
        Assert.Equal(new BookingReply("TRK-1"), await shipment.Ask(new BookShipment("Oslo"), ct));

        shipment.Tell(new ClearBooking());

        var cleared = await shipment.WaitForStateAsync(state => state.Tracking is null, ct);
        Assert.Equal(new ShipmentState(), cleared.State);
    }

    private sealed class ControlledCourier : ICourier
    {
        private int _calls;
        public int Calls => Volatile.Read(ref _calls);
        public TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<string> Tracking { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<string> Book(string destination, string deliveryId, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _calls);
            Started.TrySetResult();
            return Tracking.Task.WaitAsync(cancellationToken);
        }
    }

    private sealed class RecordingNotifier : INotifier
    {
        public TaskCompletionSource<NotifyBooking> Notification { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Send(string destination, string tracking, CancellationToken cancellationToken)
        {
            Notification.TrySetResult(new NotifyBooking(destination, tracking));
            return Task.CompletedTask;
        }
    }
}
