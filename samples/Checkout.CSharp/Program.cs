using Akka.Actor;
using Akka.Durable;
using Akka.Hosting;
using Akka.Persistence.Hosting;
using Checkout;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.AddDurableEntities();
builder.Services.AddSingleton<IPaymentGateway, DemoGateway>();
builder.Services.AddAkka("checkout", akka => akka
    .ConfigureLoggers(loggers => loggers.LogLevel = Akka.Event.LogLevel.WarningLevel)
    .WithInMemoryJournal()
    .WithDurableEntityReminders(reminders => reminders.WithInMemoryStorage())
    .WithCustomSerializer(CheckoutSerializer.CreateSerializerDetails)
    .WithStepWorkflow(PaymentWorkflow.Definition)
    .WithDurableEntity(Order.Definition));

using var host = builder.Build();
await host.StartAsync();
using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
var ct = timeout.Token;

var system = host.Services.GetRequiredService<ActorSystem>();
var order = Order.Definition.Ref(system, new EntityId("order-42"));

// 1. Place an order. The order starts a payment run and replies at once.
var reply = await order.Ask(new PlaceOrder(99.95m), ct);
Console.WriteLine($"order-42 is {reply.Status}");

// 2. The payment provider calls back. The order passes the receipt to its run.
order.Tell(new ReceivePayment("receipt-7"));

// 3. The run confirms the payment and finishes. The order records the outcome.
var paid = await order.WaitForStateAsync(state => state.Status == OrderStatus.Paid, ct);
Console.WriteLine($"order-42 is {paid.State.Status}: {paid.State.Confirmation}");

await host.StopAsync();

sealed class DemoGateway : IPaymentGateway
{
    public Task<string> Confirm(string receipt, string idempotencyKey, CancellationToken ct) =>
        Task.FromResult($"confirmed-{receipt}");
}
