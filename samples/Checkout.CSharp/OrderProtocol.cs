using Akka.Durable;
using Akka.Serialization.V2;

namespace Checkout;

// State: where the order stands. PlaceOrder replies with the state itself.
[AkkaSerializable(Manifest = "order-new-v1", AllowEmpty = true)]
public sealed record New : ICheckoutPayload;

[AkkaSerializable(Manifest = "order-placed-state-v1")]
public sealed record Placed([property: AkkaField(0)] decimal Total) : ICheckoutPayload;

[AkkaSerializable(Manifest = "order-paid-state-v1")]
public sealed record Paid([property: AkkaField(0)] string Confirmation) : ICheckoutPayload;

[AkkaSerializable(Manifest = "order-expired-state-v1", AllowEmpty = true)]
public sealed record Expired : ICheckoutPayload;

[AkkaSerializable(Manifest = "order-failed-state-v1")]
public sealed record Failed([property: AkkaField(0)] WorkGiveUpReason Reason) : ICheckoutPayload;

[AkkaSerializable(Manifest = "order-state-v1")]
public readonly union OrderState(New, Placed, Paid, Expired, Failed) : ICheckoutPayload;

// Commands: place the order and hear back its state, or pass on the payment provider's callback.
[AkkaSerializable(Manifest = "place-order-v1")]
public sealed record PlaceOrder(
    [property: AkkaField(0)] decimal Total) : ICheckoutPayload, IReplies<OrderCommand, OrderState>;

[AkkaSerializable(Manifest = "receive-payment-v1")]
public sealed record ReceivePayment(
    [property: AkkaField(0)] string Receipt) : ICheckoutPayload;

[AkkaSerializable(Manifest = "order-command-v1")]
public readonly union OrderCommand(PlaceOrder, ReceivePayment) : ICheckoutPayload;

// Events: what happened to the order.
[AkkaSerializable(Manifest = "order-placed-v1")]
public sealed record OrderPlaced(
    [property: AkkaField(0)] decimal Total) : ICheckoutPayload;

[AkkaSerializable(Manifest = "order-paid-v1")]
public sealed record OrderPaid(
    [property: AkkaField(0)] string Confirmation) : ICheckoutPayload;

[AkkaSerializable(Manifest = "order-expired-v1", AllowEmpty = true)]
public sealed record OrderExpired : ICheckoutPayload;

[AkkaSerializable(Manifest = "order-failed-v1")]
public sealed record OrderFailed(
    [property: AkkaField(0)] WorkGiveUpReason Reason) : ICheckoutPayload;

[AkkaSerializable(Manifest = "order-event-v1")]
public readonly union OrderEvent(OrderPlaced, OrderPaid, OrderExpired, OrderFailed)
    : ICheckoutPayload;

// Work: start the order's payment run and wait for its outcome.
[AkkaSerializable(Manifest = "start-payment-v1")]
public sealed record StartPayment(
    [property: AkkaField(0)] string OrderId) : ICheckoutPayload;
