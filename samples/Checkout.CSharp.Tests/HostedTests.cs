using Akka.Actor;
using Akka.Durable;
using Akka.Durable.TestKit;
using Akka.Hosting;
using Akka.Reminders;
using Akka.Reminders.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Checkout.Tests;

// Hosted tests run the order and the payment workflow together, with a journal, a reminder store
// and a clock the test controls. Every message is serialized, as if it crossed the network.
public sealed class HostedTests(ITestOutputHelper output) : DurableStepWorkflowTestKit(output)
{
    private readonly InMemoryReminderStorage _reminders = new();

    protected override bool VerifyMessageSerialization => true;

    protected override IReminderStorage CreateReminderStorage(ActorSystem system) => _reminders;

    protected override void ConfigureTestServices(
        HostBuilderContext context, IServiceCollection services)
    {
        base.ConfigureTestServices(context, services);
        services.AddSingleton<IPaymentGateway, ApprovingGateway>();
    }

    protected override void ConfigureEntities(
        AkkaConfigurationBuilder builder, IServiceProvider provider) =>
        builder.WithCustomSerializer(CheckoutSerializer.CreateSerializerDetails)
            .WithStepWorkflow(PaymentWorkflow.Definition)
            .WithDurableEntity(Order.Definition);

    [Fact]
    public async Task A_paid_order_records_the_confirmation()
    {
        var ct = AskCancellation();
        var order = Order.Definition.Ref(Sys, new EntityId("order-42"));

        await order.Ask(new PlaceOrder(99.95m), ct);
        order.Tell(new ReceivePayment("receipt-7"));

        var paid = await order.WaitForStateAsync(state => state.Status == OrderStatus.Paid, ct);
        Assert.Equal("confirmed-receipt-7", paid.State.Confirmation);
    }

    [Fact]
    public async Task An_unpaid_order_expires_when_the_wait_ends()
    {
        var ct = AskCancellation();
        var order = Order.Definition.Ref(Sys, new EntityId("order-43"));
        var payment = PaymentWorkflow.Definition.Ref(Sys, new WorkflowId("order-43"));

        await order.Ask(new PlaceOrder(99.95m), ct);
        await payment.WaitForStatusAsync(status => status.State != WorkflowRunState.NotStarted, ct);

        // The hour-long wait is a row in the reminder store. Deliver it now instead of waiting.
        var paymentWait = new ReminderEntity(PaymentWorkflow.Definition.Name.Value, "order-43");
        var waits = await _reminders.GetRemindersForEntityAsync(paymentWait, ct: ct);
        DeliverReminder(Assert.Single(waits));

        await order.WaitForStateAsync(state => state.Status == OrderStatus.Expired, ct);
    }

    private sealed class ApprovingGateway : IPaymentGateway
    {
        public Task<string> Confirm(string receipt, string idempotencyKey, CancellationToken ct) =>
            Task.FromResult($"confirmed-{receipt}");
    }
}
