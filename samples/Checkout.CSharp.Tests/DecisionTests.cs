using Akka.Durable;
using Akka.Durable.TestKit;
using Xunit;

namespace Checkout.Tests;

// Decision tests run the definitions as plain functions: no actor system, journal or clock.
public sealed class DecisionTests
{
    private static readonly WaitingForPayment Waiting = new("order-42");
    private static readonly ConfirmingPayment Confirming = new("order-42", "receipt-7");

    [Fact]
    public void A_payment_moves_the_run_to_confirmation() =>
        StepScenario.For(PaymentWorkflow.Definition)
            .Given(Waiting)
            .WhenSignal(new PaymentReceived("receipt-7"))
            .ThenMovedTo(Confirming)
            .ThenIssued(new ConfirmWithGateway("receipt-7"));

    [Fact]
    public void A_confirmed_payment_settles() =>
        StepScenario.For(PaymentWorkflow.Definition)
            .Given(Confirming)
            .WhenAnswer(new GatewayConfirmed("confirmed-7"))
            .ThenFinishedWith(new PaymentSettled("confirmed-7"));

    [Fact]
    public void An_unavailable_gateway_fails_the_payment() =>
        StepScenario.For(PaymentWorkflow.Definition)
            .Given(Confirming)
            .WhenAnswer(new GatewayUnavailable(WorkGiveUpReason.RetriesExhausted))
            .ThenFinishedWith(new PaymentFailed(WorkGiveUpReason.RetriesExhausted));

    [Fact]
    public void An_unpaid_run_expires_when_its_wait_ends() =>
        StepScenario.For(PaymentWorkflow.Definition)
            .Given(Waiting)
            .WhenWake()
            .ThenFinishedWith(new PaymentExpired("order-42"));

    [Fact]
    public void A_repeated_payment_while_confirming_is_ignored() =>
        StepScenario.For(PaymentWorkflow.Definition)
            .Given(Confirming)
            .WhenSignal(new PaymentReceived("receipt-7"))
            .ThenIgnored();

    // .Issue and .Signal check the work a decision issued.
    // The hosted tests check that the payment run is named after the order.
    [Fact]
    public void Placing_an_order_issues_a_payment_for_it()
    {
        var place = new PlaceOrder(99.95m);

        DeciderScenario.For(Order.Definition).ForEntity(new EntityId("order-42"))
            .When(place)
            .ThenPersisted(new OrderPlaced(99.95m))
            .ThenReplied(place, new OrderReply(OrderStatus.Placed))
            .Issue(new StartPayment("order-42"));
    }

    [Fact]
    public void Placing_an_order_twice_does_not_start_a_second_payment()
    {
        var place = new PlaceOrder(99.95m);

        DeciderScenario.For(Order.Definition)
            .Given(new OrderPlaced(99.95m))
            .When(place)
            .ThenNothingPersisted()
            .ThenNoWork()
            .ThenReplied(place, new OrderReply(OrderStatus.Placed));
    }

    [Fact]
    public void The_order_passes_a_payment_to_its_run() =>
        DeciderScenario.For(Order.Definition).ForEntity(new EntityId("order-42"))
            .Given(new OrderPlaced(99.95m))
            .When(new ReceivePayment("receipt-7"))
            .ThenNothingPersisted()
            .Signal(PaymentWorkflow.Definition.Of(new WorkflowId("order-42")),
                new PaymentReceived("receipt-7"));

    [Fact]
    public void The_order_records_how_the_payment_ended()
    {
        var scenario = DeciderScenario.For(Order.Definition);
        var startPayment = scenario.When(new PlaceOrder(99.95m)).SingleEffect<StartPayment>();
        var placed = scenario.Given(new OrderPlaced(99.95m));

        PaymentOutcome settled = new PaymentSettled("confirmed-7");
        PaymentOutcome expired = new PaymentExpired("order-42");
        PaymentOutcome failed = new PaymentFailed(WorkGiveUpReason.RetriesExhausted);

        placed.WhenAnswered(startPayment, settled).ThenPersisted(new OrderPaid("confirmed-7"));
        placed.WhenAnswered(startPayment, expired).ThenPersisted(new OrderExpired());
        placed.WhenAnswered(startPayment, failed)
            .ThenPersisted(new OrderFailed(WorkGiveUpReason.RetriesExhausted));
    }
}
