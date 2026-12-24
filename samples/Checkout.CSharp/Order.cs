using Akka.Durable;
using OrderContext =
    Akka.Durable.DecisionContext<Checkout.OrderState, Checkout.OrderCommand, Checkout.OrderEvent>;
using OrderDecision = Akka.Durable.Decision<Checkout.OrderCommand, Checkout.OrderEvent>;

namespace Checkout;

public static class Order
{
    private static OrderDecision Decide(OrderState state, OrderCommand command, OrderContext ctx) =>
        (state, command) switch
        {
            (New, PlaceOrder order) => ctx
                .Persist(new OrderPlaced(order.Total))
                .Then(Work.Issue(new StartPayment(ctx.EntityId.Value)))
                .Reply(order, new Placed(order.Total)),

            // Placing the same order again changes nothing: reply with where it stands.
            (_, PlaceOrder order) => ctx.Reply(order, state),

            // Pass the receipt to the payment run. If the run has not started, the signal waits.
            (Placed, ReceivePayment payment) => ctx.Then(
                PaymentWorkflow.Definition.Of(new WorkflowId(ctx.EntityId.Value))
                    .Signal(new PaymentReceived(payment.Receipt))),

            // Too early or too late. A real shop refunds a late payment; this sample does not.
            (_, ReceivePayment) => ctx.Ignore(),
        };

    private static OrderDecision OnOutcome(
        OrderState state, PaymentOutcome outcome, OrderContext ctx) =>
        outcome switch
        {
            PaymentSettled settled => ctx.Persist(new OrderPaid(settled.Confirmation)),
            PaymentExpired => ctx.Persist(new OrderExpired()),
            PaymentFailed failed => ctx.Persist(new OrderFailed(failed.Reason)),
        };

    private static OrderState Evolve(OrderState state, OrderEvent @event) =>
        @event switch
        {
            OrderPlaced placed => new Placed(placed.Total),
            OrderPaid paid => new Paid(paid.Confirmation),
            OrderExpired => new Expired(),
            OrderFailed failed => new Failed(failed.Reason),
        };

    public static readonly EntityDefinition<OrderState, OrderCommand, OrderEvent, PaymentOutcome>
        Definition = new(new EntityTypeName("order"), _ => new New(),
            Decide, OnOutcome, Evolve,
            effects: effects => effects
                // Start a payment run named after the order. The run's outcome goes to OnOutcome.
                .WorkflowEffect((StartPayment start) =>
                    PaymentWorkflow.Definition.StartWithOutcome(
                        new WorkflowId(start.OrderId), new WaitingForPayment(start.OrderId))));
}
