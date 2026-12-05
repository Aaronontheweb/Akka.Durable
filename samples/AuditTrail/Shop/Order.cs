using Akka.Serialization.V2;

namespace Akka.Durable.Samples.AuditTrail.Shop;

using OrderContext = DecisionContext<OrderState, OrderCommand, OrderEvent>;
using OrderWork = Work<OrderState, OrderCommand, OrderEvent>;

// An order. Placing it reserves stock and sets a timer. If the order is still unpaid when the
// timer fires, it expires. Nothing here knows about the caller.

/// <summary>Marks every type of the shop that the one serializer handles.</summary>
public interface IShopProtocol;

[AkkaSerializable(Manifest = "shop-order-state-v1")]
public sealed record OrderState([property: AkkaField(0)] string Status) : IShopProtocol;

// Commands
[AkkaSerializable(Manifest = "shop-place-order-v1")]
public sealed record PlaceOrder([property: AkkaField(0)] string Item) : IShopProtocol, IReplies<OrderCommand, OrderReply>
{
    public OrderCommand ToCommand() => new(this);
}

[AkkaSerializable(Manifest = "shop-pay-order-v1", AllowEmpty = true)]
public sealed record PayOrder : IShopProtocol, IReplies<OrderCommand, OrderReply>
{
    public OrderCommand ToCommand() => new(this);
}

/// <summary>The command of the timer.</summary>
[AkkaSerializable(Manifest = "shop-expire-v1", AllowEmpty = true)]
public sealed record Expire : IShopProtocol;

[AkkaSerializable(Manifest = "shop-order-command-v1")]
public readonly union OrderCommand(PlaceOrder, PayOrder, Expire) : IShopProtocol;

// Events
[AkkaSerializable(Manifest = "shop-order-placed-v1")]
public sealed record OrderPlaced([property: AkkaField(0)] string Item) : IShopProtocol;

[AkkaSerializable(Manifest = "shop-stock-confirmed-v1")]
public sealed record StockConfirmed([property: AkkaField(0)] bool Reserved) : IShopProtocol;

[AkkaSerializable(Manifest = "shop-order-paid-v1", AllowEmpty = true)]
public sealed record OrderPaid : IShopProtocol;

[AkkaSerializable(Manifest = "shop-order-expired-v1", AllowEmpty = true)]
public sealed record OrderExpired : IShopProtocol;

[AkkaSerializable(Manifest = "shop-order-event-v1")]
public readonly union OrderEvent(OrderPlaced, StockConfirmed, OrderPaid, OrderExpired) : IShopProtocol;

[AkkaSerializable(Manifest = "shop-order-reply-v1")]
public sealed record OrderReply([property: AkkaField(0)] string Status) : IShopProtocol;

public static class Order
{
    public static EntityDefinition<OrderState, OrderCommand, OrderEvent> Definition(TimeSpan expireAfter) => new(
        new EntityTypeName("order"),
        _ => new OrderState("new"),
        (state, command, ctx) => Decide(state, command, ctx, expireAfter),
        Evolve);

    private static Decision<OrderCommand, OrderEvent> Decide(
        OrderState state, OrderCommand command, OrderContext ctx, TimeSpan expireAfter) =>
        command switch
        {
            PlaceOrder c when state.Status == "new" => ctx.Persist(new OrderPlaced(c.Item))
                .Then(OrderWork.Ask(Stock.Definition.At(new EntityId(c.Item)), new Reserve(ctx.EntityId.Value),
                    Retry.Once, then: OnReserved, gaveUp: OnReservationGaveUp))
                .Schedule("expire", expireAfter, new Expire())
                .Reply(c, new OrderReply("placed")),
            PlaceOrder c => ctx.None().Reply(c, new OrderReply(state.Status)),

            PayOrder c when state.Status == "placed" => ctx.Persist(new OrderPaid()).Reply(c, new OrderReply("paid")),
            PayOrder c => ctx.None().Reply(c, new OrderReply(state.Status)),

            // The timer fired. Only an unpaid order expires.
            Expire when state.Status == "placed" => ctx.Persist(new OrderExpired()),
            Expire => ctx.Ignore(),

        };

    private static Decision<OrderCommand, OrderEvent> OnReserved(OrderState state, StockReply reply, OrderContext ctx) =>
        ctx.Persist(new StockConfirmed(true));

    private static Decision<OrderCommand, OrderEvent> OnReservationGaveUp(OrderState state, OrderContext ctx) =>
        ctx.Persist(new StockConfirmed(false));

    private static OrderState Evolve(OrderState state, OrderEvent @event) =>
        @event switch
        {
            OrderPlaced => new OrderState("placed"),
            OrderPaid => new OrderState("paid"),
            OrderExpired => new OrderState("expired"),
            StockConfirmed => state,
        };
}
