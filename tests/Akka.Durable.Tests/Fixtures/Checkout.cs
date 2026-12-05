using System.Collections.Concurrent;
using Akka.Actor;
using Akka.Serialization;
using Akka.Serialization.V2;
using Microsoft.Extensions.DependencyInjection;

// Its own namespace: names such as Reserved and Charged are too general to share with other fixtures.
namespace Akka.Durable.Tests.Fixtures.Checkouts;

// A checkout workflow: reserve stock, charge the card, and undo the order when the charge is declined.
// Work that gets no answer sends the workflow to NeedsAttention, which opens a support ticket and waits.

public interface ICheckoutProtocol;

// Input
[AkkaSerializable(Manifest = "checkout-place-order-v1")]
public sealed record PlaceOrder(
    [property: AkkaField(0)] string Order,
    [property: AkkaField(1)] int Total) : ICheckoutProtocol;

// States
[AkkaSerializable(Manifest = "checkout-reserving-v1", AllowEmpty = true)]
public sealed record Reserving : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-charging-v1")]
public sealed record Charging([property: AkkaField(0)] string Reservation) : ICheckoutProtocol;

/// <summary>Compensation, then end with <see cref="Then"/>: a state that holds an outcome.</summary>
[AkkaSerializable(Manifest = "checkout-undoing-v1")]
public sealed record Undoing([property: AkkaField(0)] CheckoutOutcome Then) : ICheckoutProtocol;

/// <summary>Waiting for a person. Holds the state it came from: the state union inside one of its own cases.</summary>
[AkkaSerializable(Manifest = "checkout-needs-attention-v1")]
public sealed record NeedsAttention(
    [property: AkkaField(0)] CheckoutState Was,
    [property: AkkaField(1)] string Why) : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-state-v1")]
public readonly union CheckoutState(Reserving, Charging, Undoing, NeedsAttention) : ICheckoutProtocol;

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

/// <summary>The undo did not go through this time. The table issues it again.</summary>
[AkkaSerializable(Manifest = "checkout-undo-refused-v1", AllowEmpty = true)]
public sealed record UndoRefused : ICheckoutProtocol;

/// <summary>A piece of work got no answer.</summary>
[AkkaSerializable(Manifest = "checkout-work-stuck-v1")]
public sealed record WorkStuck(
    [property: AkkaField(0)] string What,
    [property: AkkaField(1)] GaveUpReason Reason) : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-ticket-opened-v1", AllowEmpty = true)]
public sealed record TicketOpened : ICheckoutProtocol;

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
public readonly union CheckoutFact(
    Reserved, OutOfStock, Charged, Declined, Undone, UndoRefused, WorkStuck, TicketOpened,
    CancelRequested, OperatorSaidRetry, OperatorSaidAbandon) : ICheckoutProtocol;

/// <summary>An operator tool's own message. It is not a checkout fact; the workflow accepts it as one.</summary>
[AkkaSerializable(Manifest = "checkout-operator-decision-v1")]
public sealed record OperatorDecision([property: AkkaField(0)] bool Retry) : ICheckoutProtocol;

// Outcomes
[AkkaSerializable(Manifest = "checkout-order-placed-v1")]
public sealed record OrderPlaced([property: AkkaField(0)] string Charge) : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-order-failed-v1")]
public sealed record OrderFailed([property: AkkaField(0)] string Reason) : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-order-cancelled-v1")]
public sealed record OrderCancelled([property: AkkaField(0)] string Reason) : ICheckoutProtocol;

[AkkaSerializable(Manifest = "checkout-outcome-v1")]
public readonly union CheckoutOutcome(OrderPlaced, OrderFailed, OrderCancelled) : ICheckoutProtocol;

// Effects. Plain records: they never leave the process.
public sealed record ReserveStock(string Order);
public sealed record ChargeCard(string Order, int Total);
public sealed record UndoOrder(string Order);
public sealed record OpenSupportTicket(string Checkout, string Why);

[AkkaSerializer<ICheckoutProtocol>("checkout-test", 22601)]
public sealed partial class CheckoutSerializer : AkkaSerializer
{
    public static partial SerializerDetails CreateSerializerDetails(ExtendedActorSystem system);
}

public static class Checkout
{
    public static readonly WorkflowDefinition<PlaceOrder, CheckoutState, CheckoutFact, CheckoutOutcome> Definition =
        new(new WorkflowTypeName("checkouts"),
            InitialState: _ => new Reserving(),
            Work,
            Decide,
            Cancel: request => new CancelRequested(request.Reason, request.By),
            GaveUp: failure => new WorkStuck(failure.What, failure.Reason));

    /// <summary>The same checkout, which also takes an operator tool's own message as a fact.</summary>
    public static readonly WorkflowDefinition<PlaceOrder, CheckoutState, CheckoutFact, CheckoutOutcome> WithOperatorTool =
        Definition.Accepts<OperatorDecision>(decision =>
            decision.Retry ? new OperatorSaidRetry() : new OperatorSaidAbandon());

    /// <summary>The work each state needs. Every effect is built from the state and the input alone.</summary>
    public static WorkList<CheckoutFact> Work(CheckoutState state, WorkContext<PlaceOrder, CheckoutFact> ctx) =>
        state switch
        {
            Reserving => ctx.Execute(new ReserveStock(ctx.Input.Order)),
            Charging => ctx.Execute(new ChargeCard(ctx.Input.Order, ctx.Input.Total)),
            Undoing => ctx.Execute(new UndoOrder(ctx.Input.Order)),
            NeedsAttention attention => ctx.Execute(new OpenSupportTicket(ctx.Id.Value, attention.Why)),
        };

    /// <summary>
    /// The fact table. It has no catch-all arm: it compiles only because every pair of state and fact is
    /// covered, and this project treats warnings as errors.
    /// </summary>
    public static Transition<CheckoutState, CheckoutOutcome> Decide(
        CheckoutState state, CheckoutFact fact, DecideContext<PlaceOrder, CheckoutState, CheckoutOutcome> ctx) =>
        (state, fact) switch
        {
            (Reserving, Reserved reserved) => ctx.Next(new Charging(reserved.Reservation)),
            (Reserving, OutOfStock) => ctx.Finish(new OrderFailed("out of stock")),

            (Charging, Charged charged) => ctx.Finish(new OrderPlaced(charged.Charge)),
            (Charging, Declined declined) => ctx.Next(new Undoing(new OrderFailed(declined.Reason))),

            (Undoing undoing, Undone) => ctx.Finish(undoing.Then),
            (Undoing, UndoRefused) => ctx.Again(),

            // Work that got no answer: a person decides. The state it came from is kept.
            (Reserving or Charging or Undoing, WorkStuck stuck) =>
                ctx.Next(new NeedsAttention(state, $"{stuck.What} {stuck.Reason}")),
            (NeedsAttention, TicketOpened) => ctx.Stay(),
            (NeedsAttention, WorkStuck) => ctx.Stay(),

            // A person decides what happens to a checkout that needs attention.
            (NeedsAttention attention, OperatorSaidRetry) => ctx.Next(attention.Was),
            (NeedsAttention attention, OperatorSaidAbandon) => ctx.Next(new Undoing(new OrderFailed(attention.Why))),

            // A cancel undoes the order, unless it is already being undone or waits for a person.
            (Reserving or Charging, CancelRequested cancel) => ctx.Next(new Undoing(new OrderCancelled(cancel.Reason))),
            (Undoing or NeedsAttention, CancelRequested) => ctx.Stay(),

            // Pairs that should not happen, written out so that a new state or fact does not compile until it is placed.
            (Reserving, Charged or Declined or Undone or UndoRefused or TicketOpened) => ctx.Unexpected(),
            (Charging, Reserved or OutOfStock or Undone or UndoRefused or TicketOpened) => ctx.Unexpected(),
            (Undoing, Reserved or OutOfStock or Charged or Declined or TicketOpened) => ctx.Unexpected(),
            (NeedsAttention, Reserved or OutOfStock or Charged or Declined or Undone or UndoRefused) => ctx.Unexpected(),
            (Reserving or Charging or Undoing, OperatorSaidRetry or OperatorSaidAbandon) => ctx.Unexpected(),
        };
}

/// <summary>
/// What the checkout's services do in a test, and what they were asked to do. Each handler records the
/// effect it received and then answers the way the test set it up.
/// </summary>
public sealed class CheckoutServices
{
    private readonly ConcurrentQueue<object> _issued = new();
    private readonly ConcurrentQueue<EffectDelivery> _deliveries = new();

    /// <summary>Every effect a handler received, in order.</summary>
    public IReadOnlyList<object> Issued => [.. _issued];

    /// <summary>The delivery each handler call received, in the same order as <see cref="Issued"/>.</summary>
    public IReadOnlyList<EffectDelivery> Deliveries => [.. _deliveries];

    public Func<ReserveStock, CancellationToken, Task<CheckoutFact>> Reserve { get; set; } =
        (effect, _) => Task.FromResult<CheckoutFact>(new Reserved($"res-{effect.Order}"));

    public Func<ChargeCard, CancellationToken, Task<CheckoutFact>> Charge { get; set; } =
        (effect, _) => Task.FromResult<CheckoutFact>(new Charged($"charge-{effect.Order}"));

    public Func<UndoOrder, CancellationToken, Task<CheckoutFact>> Undo { get; set; } =
        (_, _) => Task.FromResult<CheckoutFact>(new Undone());

    public Func<OpenSupportTicket, CancellationToken, Task<CheckoutFact>> OpenTicket { get; set; } =
        (_, _) => Task.FromResult<CheckoutFact>(new TicketOpened());

    internal Task<CheckoutFact> Run<TEffect>(
        TEffect effect, EffectDelivery delivery, Func<TEffect, CancellationToken, Task<CheckoutFact>> answer,
        CancellationToken ct)
        where TEffect : notnull
    {
        _deliveries.Enqueue(delivery);
        _issued.Enqueue(effect);
        return answer(effect, ct);
    }
}

public sealed class ReserveStockHandler(CheckoutServices services) : IEffectHandler<ReserveStock, CheckoutFact>
{
    public Task<CheckoutFact> HandleAsync(ReserveStock effect, EffectDelivery delivery, CancellationToken cancellationToken) =>
        services.Run(effect, delivery, services.Reserve, cancellationToken);
}

public sealed class ChargeCardHandler(CheckoutServices services) : IEffectHandler<ChargeCard, CheckoutFact>
{
    public Task<CheckoutFact> HandleAsync(ChargeCard effect, EffectDelivery delivery, CancellationToken cancellationToken) =>
        services.Run(effect, delivery, services.Charge, cancellationToken);
}

public sealed class UndoOrderHandler(CheckoutServices services) : IEffectHandler<UndoOrder, CheckoutFact>
{
    public Task<CheckoutFact> HandleAsync(UndoOrder effect, EffectDelivery delivery, CancellationToken cancellationToken) =>
        services.Run(effect, delivery, services.Undo, cancellationToken);
}

public sealed class OpenSupportTicketHandler(CheckoutServices services) : IEffectHandler<OpenSupportTicket, CheckoutFact>
{
    public Task<CheckoutFact> HandleAsync(OpenSupportTicket effect, EffectDelivery delivery, CancellationToken cancellationToken) =>
        services.Run(effect, delivery, services.OpenTicket, cancellationToken);
}

public static class CheckoutHandlers
{
    public static IServiceCollection AddCheckoutHandlers(this IServiceCollection services) => services
        .AddSingleton<CheckoutServices>()
        .AddWorkflowEffectHandler<ReserveStock, CheckoutFact, ReserveStockHandler>()
        .AddWorkflowEffectHandler<ChargeCard, CheckoutFact, ChargeCardHandler>()
        .AddWorkflowEffectHandler<UndoOrder, CheckoutFact, UndoOrderHandler>()
        .AddWorkflowEffectHandler<OpenSupportTicket, CheckoutFact, OpenSupportTicketHandler>();
}
