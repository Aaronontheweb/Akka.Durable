using Akka.Actor;
using Akka.Durable;
using Akka.Serialization;
using Akka.Serialization.V2;
using ShipmentContext = Akka.Durable.DecisionContext<FirstEntity.ShipmentState, FirstEntity.ShipmentCommand, FirstEntity.ShipmentEvent>;
using ShipmentDecision = Akka.Durable.Decision<FirstEntity.ShipmentCommand, FirstEntity.ShipmentEvent>;

namespace FirstEntity;

public interface IShipmentPayload;

[AkkaSerializer<IShipmentPayload>("shipment", 7301)]
public sealed partial class ShipmentSerializer : AkkaSerializer
{
    public static partial SerializerDetails CreateSerializerDetails(ExtendedActorSystem system);
}

[AkkaSerializable(Manifest = "shipment-state-v1")]
public sealed record ShipmentState(
    [property: AkkaField(0)] bool BookingInFlight = false,
    [property: AkkaField(1)] string? Tracking = null) : IShipmentPayload;

[AkkaSerializable(Manifest = "shipment-book-v1")]
public sealed record BookShipment([property: AkkaField(0)] string Destination)
    : IShipmentPayload, IReplies<ShipmentCommand, BookingReply>;

[AkkaSerializable(Manifest = "shipment-clear-booking-v1", AllowEmpty = true)]
public sealed record ClearBooking : IShipmentPayload;

[AkkaSerializable(Manifest = "shipment-command-v1")]
public readonly union ShipmentCommand(BookShipment, ClearBooking) : IShipmentPayload;

[AkkaSerializable(Manifest = "shipment-reply-v1")]
public sealed record BookingReply(
    [property: AkkaField(0)] string? Tracking = null,
    [property: AkkaField(1)] string? Error = null) : IShipmentPayload;

[AkkaSerializable(Manifest = "shipment-booking-started-v1", AllowEmpty = true)]
public sealed record BookingStarted : IShipmentPayload;

[AkkaSerializable(Manifest = "shipment-booking-succeeded-v1")]
public sealed record BookingSucceeded([property: AkkaField(0)] string Tracking) : IShipmentPayload;

[AkkaSerializable(Manifest = "shipment-booking-failed-v1", AllowEmpty = true)]
public sealed record BookingFailed : IShipmentPayload;

[AkkaSerializable(Manifest = "shipment-booking-cleared-v1", AllowEmpty = true)]
public sealed record BookingCleared : IShipmentPayload;

[AkkaSerializable(Manifest = "shipment-event-v1")]
public readonly union ShipmentEvent(BookingStarted, BookingSucceeded, BookingFailed, BookingCleared) : IShipmentPayload;

[AkkaSerializable(Manifest = "shipment-book-courier-v1")]
public sealed record BookCourier([property: AkkaField(0)] BookShipment Request) : IShipmentPayload;

[AkkaSerializable(Manifest = "shipment-notify-v1")]
public sealed record NotifyBooking(
    [property: AkkaField(0)] string Destination,
    [property: AkkaField(1)] string Tracking) : IShipmentPayload;

public interface ICourier
{
    Task<string> Book(string destination, string deliveryId, CancellationToken cancellationToken);
}

public interface INotifier
{
    Task Send(string destination, string tracking, CancellationToken cancellationToken);
}

public sealed record CourierBooked(BookShipment Request, string Tracking);
public sealed record CourierGaveUp(BookShipment Request, WorkGiveUpReason Reason);
public readonly union BookingOutcome(CourierBooked, CourierGaveUp);

public static class Shipment
{
    public static readonly EntityDefinition<ShipmentState, ShipmentCommand, ShipmentEvent, BookingOutcome> Definition =
        new(new EntityTypeName("shipment"), _ => new ShipmentState(), Decide, OnOutcome, Evolve,
            effects: e => e
                .Effect((ICourier courier, BookCourier effect) =>
                        courier.Book(effect.Request.Destination, Durable.Delivery.Id, Durable.Token),
                    answer: (effect, tracking) => new CourierBooked(effect.Request, tracking),
                    gaveUp: (effect, failure) => new CourierGaveUp(effect.Request, failure.Reason),
                    retry: Retry.Every(TimeSpan.FromSeconds(1), attempts: 3))
                .Effect((INotifier notifier, NotifyBooking effect) =>
                    notifier.Send(effect.Destination, effect.Tracking, Durable.Token)));

    private static ShipmentDecision Decide(ShipmentState state, ShipmentCommand command,
        ShipmentContext ctx) =>
        (state, command) switch
        {
            (_, BookShipment request) when string.IsNullOrWhiteSpace(request.Destination) => ctx.Fail("Destination is required."),
            ({ BookingInFlight: true }, BookShipment request) => ctx.Reply(request, new BookingReply(Error: "Booking is in progress")),
            ({ Tracking: { } tracking }, BookShipment request) => ctx.Reply(request, new BookingReply(tracking)),
            (_, BookShipment request) => ctx.Persist(new BookingStarted()).Then(Work.Issue(new BookCourier(request))),
            ({ Tracking: not null }, ClearBooking) => ctx.Persist(new BookingCleared()),
            (_, ClearBooking) => ctx.Ignore(),
        };

    private static ShipmentDecision OnOutcome(ShipmentState state, BookingOutcome outcome,
        ShipmentContext ctx) =>
        outcome switch
        {
            CourierBooked booked => ctx.Persist(new BookingSucceeded(booked.Tracking))
                .Then(Work.Issue(new NotifyBooking(booked.Request.Destination, booked.Tracking)))
                .Reply(booked.Request, new BookingReply(booked.Tracking)),
            CourierGaveUp failure => ctx.Persist(new BookingFailed())
                .Reply(failure.Request, new BookingReply(Error: failure.Reason.ToString())),
        };

    private static ShipmentState Evolve(ShipmentState state, ShipmentEvent @event) =>
        @event switch
        {
            BookingStarted => state with { BookingInFlight = true },
            BookingSucceeded booked => new ShipmentState(Tracking: booked.Tracking),
            BookingFailed or BookingCleared => new ShipmentState(),
        };
}
