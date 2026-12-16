using Akka.Actor;
using Akka.Serialization;
using Akka.Serialization.V2;

// Its own namespace: names such as Reserved and Charged are too general to share with other fixtures.
namespace Akka.Durable.Tests.Fixtures.Checkouts;

// A checkout workflow: reserve stock, charge the card, and undo the order when the charge is declined.
// When a call exhausts its attempts, the checkout opens a support ticket and waits for an operator.

public interface ICheckoutProtocol;

// Input
[AkkaSerializable(Manifest = "checkout-place-order-v1")]
public sealed record PlaceOrder(
    [property: AkkaField(0)] string Order,
    [property: AkkaField(1)] int Total) : ICheckoutProtocol;

// Facts
[AkkaSerializable(Manifest = "checkout-reserved-v1")]
public sealed record Reserved([property: AkkaField(0)] string Reservation) : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-out-of-stock-v1", AllowEmpty = true)]
public sealed record OutOfStock : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-charged-v1")]
public sealed record Charged([property: AkkaField(0)] string Charge) : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-declined-v1")]
public sealed record Declined([property: AkkaField(0)] string Reason) : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-undone-v1", AllowEmpty = true)]
public sealed record Undone : ICheckoutProtocol;

/// <summary>The undo did not go through this time. The workflow tries again.</summary>
[AkkaSerializable(Manifest = "checkout-undo-refused-v1", AllowEmpty = true)]
public sealed record UndoRefused : ICheckoutProtocol;

/// <summary>A piece of work got no answer.</summary>
[AkkaSerializable(Manifest = "checkout-work-stuck-v1")]
public sealed record WorkStuck(
    [property: AkkaField(0)] string What,
    [property: AkkaField(1)] WorkGiveUpReason Reason) : ICheckoutProtocol;

/// <summary>Someone asked to stop the checkout.</summary>
/// <param name="Reason">Why the checkout should stop.</param>
/// <param name="By">Who or what asked: an id, not a person's name.</param>
[AkkaSerializable(Manifest = "checkout-cancel-requested-v1")]
public sealed record CancelRequested(
    [property: AkkaField(0)] string Reason,
    [property: AkkaField(1)] string By) : ICheckoutProtocol;

/// <summary>A person looked at the checkout and wants the step it was stuck in tried again.</summary>
[AkkaSerializable(Manifest = "checkout-operator-said-retry-v1", AllowEmpty = true)]
public sealed record OperatorSaidRetry : ICheckoutProtocol;

/// <summary>A person looked at the checkout and wants the order undone.</summary>
[AkkaSerializable(Manifest = "checkout-operator-said-abandon-v1", AllowEmpty = true)]
public sealed record OperatorSaidAbandon : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-fact-v1")]
public readonly union CheckoutFact(Reserved, OutOfStock, Charged, Declined, Undone, UndoRefused, WorkStuck) : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-signal-v1")]
public readonly union CheckoutSignal(CancelRequested, OperatorSaidRetry, OperatorSaidAbandon) : ICheckoutProtocol;

// Outcomes
[AkkaSerializable(Manifest = "checkout-order-placed-v1")]
public sealed record OrderPlaced([property: AkkaField(0)] string Charge) : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-order-failed-v1")]
public sealed record OrderFailed([property: AkkaField(0)] string Reason) : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-order-cancelled-v1")]
public sealed record OrderCancelled([property: AkkaField(0)] string Reason) : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-outcome-v1")]
public readonly union CheckoutOutcome(OrderPlaced, OrderFailed, OrderCancelled) : ICheckoutProtocol;

[AkkaSerializer<ICheckoutProtocol>("checkout-test", 22601)]
public sealed partial class CheckoutSerializer : AkkaSerializer;

public interface ICheckoutServices
{
    BoundedRetry ChargePolicy { get; }
    Task<CheckoutFact> Reserve(string order, WorkDelivery delivery, CancellationToken cancellation);
    Task<CheckoutFact> Charge(string order, int total, WorkDelivery delivery, CancellationToken cancellation);
    Task<CheckoutFact> Undo(string order, WorkDelivery delivery, CancellationToken cancellation);
    Task OpenTicket(string order, string reason, WorkDelivery delivery, CancellationToken cancellation);
}

public sealed class CheckoutServices : ICheckoutServices
{
    public System.Collections.Concurrent.ConcurrentQueue<(string Operation, WorkDelivery Delivery)> Issued { get; } = new();
    public Func<CancellationToken, Task<CheckoutFact>> ReserveAnswer { get; set; } = _ => Task.FromResult<CheckoutFact>(new Reserved("reservation"));
    public BoundedRetry ChargePolicy { get; set; } = Retry.Once;
    public Func<CancellationToken, Task<CheckoutFact>> ChargeAnswer { get; set; } = _ => Task.FromResult<CheckoutFact>(new Charged("charge"));
    public Func<CancellationToken, Task<CheckoutFact>> UndoAnswer { get; set; } = _ => Task.FromResult<CheckoutFact>(new Undone());

    public Task<CheckoutFact> Reserve(string order, WorkDelivery delivery, CancellationToken cancellation)
    {
        Issued.Enqueue(("reserve", delivery));
        return ReserveAnswer(cancellation);
    }

    public Task<CheckoutFact> Charge(string order, int total, WorkDelivery delivery, CancellationToken cancellation)
    {
        Issued.Enqueue(("charge", delivery));
        return ChargeAnswer(cancellation);
    }

    public Task<CheckoutFact> Undo(string order, WorkDelivery delivery, CancellationToken cancellation)
    {
        Issued.Enqueue(("undo", delivery));
        return UndoAnswer(cancellation);
    }

    public Task OpenTicket(string order, string reason, WorkDelivery delivery, CancellationToken cancellation)
    {
        Issued.Enqueue(("ticket", delivery));
        return Task.CompletedTask;
    }
}

[AkkaSerializable(Manifest = "checkout-charging-v1")]
public sealed record Charging([property: AkkaField(0)] string Order, [property: AkkaField(1)] int Total) : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-needs-operator-v1")]
public sealed record NeedsOperator([property: AkkaField(0)] string Order, [property: AkkaField(1)] string Error) : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-reserve-v1")]
public sealed record Reserve([property: AkkaField(0)] string Order) : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-open-ticket-v1")]
public sealed record OpenTicket([property: AkkaField(0)] string Order, [property: AkkaField(1)] string Error) : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-reserve-result-v1")]
public sealed record ReserveResult([property: AkkaField(0)] CheckoutFact Value) : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-charge-result-v1")]
public sealed record ChargeResult([property: AkkaField(0)] CheckoutFact Value) : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-failure-v1")]
public sealed record CheckoutFailure([property: AkkaField(0)] string Error) : ICheckoutProtocol;

public readonly union CheckoutStep(PlaceOrder, Charging, NeedsOperator);
public readonly union CheckoutAnswer(ReserveResult, ChargeResult, CheckoutFailure);

public static class Checkout
{
    public static readonly StepWorkflow<CheckoutStep, CheckoutSignal, CheckoutAnswer, CheckoutOutcome> Definition =
        new(new WorkflowName("checkouts"), steps => steps
            .Step<PlaceOrder>(enter: order => Work.Issue(new Reserve(order.Order)),
                on: on => on.Answer<ReserveResult>((step, answer, ctx) => answer.Value is Reserved
                        ? ctx.Go(new Charging(step.Order, step.Total))
                        : ctx.Finish(new OrderFailed("out of stock")))
                    .Answer<CheckoutFailure>((step, answer, ctx) => ctx.Go(new NeedsOperator(step.Order, answer.Error))))
            .Step<Charging>(enter: step => Work.Issue(step), on: on =>
                on.Answer<ChargeResult>((_, answer, ctx) => answer.Value is Charged paid
                    ? ctx.Finish(new OrderPlaced(paid.Charge))
                    : ctx.Finish(new OrderFailed("charge declined"))))
            .Step<NeedsOperator>(enter: step => Work.Issue(new OpenTicket(step.Order, step.Error)),
                on: on => on.Signal<OperatorSaidAbandon>((_, _, ctx) => ctx.Finish(new OrderFailed("reservation failed"))))
            .InEveryStep(on => on.Ignore<OperatorSaidAbandon>().Ignore<OperatorSaidRetry>()
                .Signal<CancelRequested>((_, cancel, ctx) => ctx.Finish(new OrderCancelled(cancel.Reason)))),
            effects => effects
                .Effect((EffectContext context, ICheckoutServices service, Reserve reserve) => service.Reserve(reserve.Order, context.Delivery, context.Token),
                    answer: (_, value) => new ReserveResult(value),
                    gaveUp: (_, failure) => new CheckoutFailure(failure.Error), retry: Retry.Once)
                .Effect((EffectContext context, ICheckoutServices service, Charging charge) => service.Charge(charge.Order, charge.Total, context.Delivery, context.Token),
                    answer: (_, value) => new ChargeResult(value))
                .Effect((EffectContext context, ICheckoutServices service, OpenTicket ticket) => service.OpenTicket(ticket.Order, ticket.Error, context.Delivery, context.Token)));
}
