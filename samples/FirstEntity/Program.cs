using Akka.Durable;
using Akka.Hosting;
using Akka.Persistence.Hosting;
using FirstEntity;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddDurableEntities();
builder.Services.AddScoped<ICourier, DemoCourier>();
builder.Services.AddScoped<INotifier, ConsoleNotifier>();
builder.Services.AddAkka("shipping", akka => akka
    .WithInMemoryJournal()
    .WithInMemorySnapshotStore()
    .WithDurableEntityReminders(reminders => reminders.WithInMemoryStorage())
    .WithCustomSerializer(ShipmentSerializer.CreateSerializerDetails)
    .WithDurableEntity(Shipment.Definition));

using var host = builder.Build();
await host.StartAsync();
try
{
    var shipments = host.Services.GetRequiredService<IDurableEntityRefs<ShipmentCommand, ShipmentState, ShipmentEvent>>();
    var shipment = shipments.Get(new EntityId("shipment-42"));
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
    var reply = await shipment.Ask(new BookShipment("Oslo"), timeout.Token);
    Console.WriteLine(reply.Tracking ?? reply.Error);
    shipment.Tell(new ClearBooking());
    await shipment.WaitForStateAsync(state => state.Tracking is null, timeout.Token);
}
finally
{
    await host.StopAsync();
}

sealed class DemoCourier : ICourier
{
    public Task<string> Book(string destination, string deliveryId, CancellationToken cancellationToken) =>
        Task.FromResult($"tracking-{deliveryId}");
}

sealed class ConsoleNotifier : INotifier
{
    public Task Send(string destination, string tracking, CancellationToken cancellationToken)
    {
        Console.WriteLine($"Booked shipment to {destination} as {tracking}");
        return Task.CompletedTask;
    }
}
