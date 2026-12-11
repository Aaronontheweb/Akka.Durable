// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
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
public sealed partial class CheckoutSerializer : AkkaSerializer
{
    public static partial SerializerDetails CreateSerializerDetails(ExtendedActorSystem system);
}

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

public sealed class Checkout(ICheckoutServices services) : Workflow<PlaceOrder, CheckoutSignal, CheckoutOutcome>
{
    public static readonly WorkflowType<PlaceOrder, CheckoutSignal, CheckoutOutcome> Definition = Define<Checkout>("checkouts");

    protected override async Durable<CheckoutOutcome> Run(PlaceOrder input, WorkflowContext<CheckoutSignal> ctx)
    {
        while (true)
        {
            var reserved = await ctx.Call(() => services.Reserve(input.Order, Durable.Delivery, Durable.Token),
                Retry.Once, gaveUp: _ => new WorkStuck("reserve", WorkGiveUpReason.RetriesExhausted));
            if (reserved is OutOfStock) return new OrderFailed("out of stock");
            if (reserved is Reserved) break;
            if (reserved is not WorkStuck failure) throw new InvalidOperationException("Expected a reserve answer.");

            await ctx.Call(() => services.OpenTicket(input.Order, failure.What, Durable.Delivery, Durable.Token));
            var signal = await ctx.Wait();
            if (signal is OperatorSaidRetry) continue;
            return signal switch
            {
                CancelRequested cancel => new OrderCancelled(cancel.Reason),
                OperatorSaidAbandon => new OrderFailed("reservation failed"),
                OperatorSaidRetry => throw new InvalidOperationException("The retry starts a new reservation."),
            };
        }

        CheckoutOutcome result;
        while (true)
        {
            var charged = await ctx.Call(() => services.Charge(input.Order, input.Total, Durable.Delivery, Durable.Token),
                services.ChargePolicy, gaveUp: _ => new WorkStuck("charge", WorkGiveUpReason.RetriesExhausted));
            var pending = await ctx.Wait(until: ctx.Now);
            if (pending.Value is WorkflowSignal<CheckoutSignal> { Signal.Value: CancelRequested stopped })
            {
                result = new OrderCancelled(stopped.Reason);
                break;
            }
            if (charged is Charged paid) return new OrderPlaced(paid.Charge);
            if (charged is Declined declined)
            {
                result = new OrderFailed(declined.Reason);
                break;
            }
            if (charged is not WorkStuck failure) throw new InvalidOperationException("Expected a charge answer.");

            await ctx.Call(() => services.OpenTicket(input.Order, failure.What, Durable.Delivery, Durable.Token));
            var signal = await ctx.Wait();
            if (signal is OperatorSaidRetry) continue;
            result = signal switch
            {
                CancelRequested cancel => new OrderCancelled(cancel.Reason),
                OperatorSaidAbandon => new OrderFailed("charge failed"),
                OperatorSaidRetry => throw new InvalidOperationException("The retry starts a new charge."),
            };
            break;
        }

        while (true)
        {
            var answer = await ctx.Call(() => services.Undo(input.Order, Durable.Delivery, Durable.Token));
            if (answer is Undone) return result;
            if (answer is not UndoRefused) throw new InvalidOperationException("Expected an undo answer.");
        }
    }
}
