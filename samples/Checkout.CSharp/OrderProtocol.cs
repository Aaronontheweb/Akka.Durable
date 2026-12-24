using Akka.Durable;
using Akka.Serialization.V2;

namespace Checkout;

// The enum values are stored. Never renumber them.
public enum OrderStatus { New = 0, Placed = 1, Paid = 2, Expired = 3, Failed = 4 }

[AkkaSerializable(Manifest = "order-state-v1")]
public sealed record OrderState(
    [property: AkkaField(0)] OrderStatus Status = OrderStatus.New,
    [property: AkkaField(1)] decimal Total = 0,
    [property: AkkaField(2)] string? Confirmation = null,
    [property: AkkaField(3)] WorkGiveUpReason? FailureReason = null) : ICheckoutPayload;

// Commands: place the order and hear back its status, or pass on the payment provider's callback.
[AkkaSerializable(Manifest = "place-order-v1")]
public sealed record PlaceOrder(
    [property: AkkaField(0)] decimal Total) : ICheckoutPayload, IReplies<OrderCommand, OrderReply>;

[AkkaSerializable(Manifest = "receive-payment-v1")]
public sealed record ReceivePayment(
    [property: AkkaField(0)] string Receipt) : ICheckoutPayload;

[AkkaSerializable(Manifest = "order-command-v1")]
public readonly union OrderCommand(PlaceOrder, ReceivePayment) : ICheckoutPayload;

[AkkaSerializable(Manifest = "order-reply-v1")]
public sealed record OrderReply(
    [property: AkkaField(0)] OrderStatus Status) : ICheckoutPayload;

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
