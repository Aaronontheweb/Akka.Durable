# Build your first C# entity

Part of the [Akka.Durable guide](../README.md#guide).

A shipment asks a courier for a tracking number. The entity keeps one booking in flight. It replies when the courier answers or gives up. After a successful booking, it also sends a notification. Send `ClearBooking` to clear a saved tracking number.

Use .NET 11. Create a console project and add the core package.

```sh
dotnet new console -n FirstEntity -f net11.0
cd FirstEntity
dotnet add package Aaron.Akka.Durable --prerelease
dotnet add package Akka.Serialization.V2 --version <akka-version>
dotnet add package Akka.Persistence.Hosting --version <akka-version>
dotnet add package Microsoft.Extensions.Hosting
```

Replace `<akka-version>` with the Akka.NET version that `Aaron.Akka.Durable` depends on. NuGet lists it under the package's dependencies. Do not take the latest Akka.NET beta from NuGet: NuGet does not sort the Akka.NET beta numbers in release order.

Set `<LangVersion>preview</LangVersion>` in the project file to use C# unions.

## Define the stored records

Put the protocol and the definition below in `Shipment.cs`. Give each stored type an explicit manifest. Keep the manifest and field numbers when you rename a type or field. The two `using` aliases are optional C# syntax for shorter decision signatures.

```csharp
using Akka.Durable;
using Akka.Serialization.V2;
using ShipmentContext = Akka.Durable.DecisionContext<FirstEntity.ShipmentState, FirstEntity.ShipmentCommand, FirstEntity.ShipmentEvent>;
using ShipmentDecision = Akka.Durable.Decision<FirstEntity.ShipmentCommand, FirstEntity.ShipmentEvent>;

namespace FirstEntity;

public interface IShipmentPayload;

[AkkaSerializer<IShipmentPayload>("shipment", 7301)]
public sealed partial class ShipmentSerializer : AkkaSerializer;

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
```

## Decide commands and outcomes

Append the code below to `Shipment.cs`. The first request writes `BookingStarted` and the courier effect in one batch. A second request while the courier runs gets a reply that says the booking is in progress. It issues no work. `ClearBooking` uses `Tell` and has no reply. It clears a saved booking and leaves an in-flight booking alone.

The courier gets the same delivery ID on each attempt. Use that ID as an idempotency key when you call a real courier. After three total attempts, the entity clears the in-flight state and replies with the reason. A successful answer writes the tracking number and issues the notification. The notifier needs no outcome mapping. Register both handlers in the definition constructor with `effects:`.

```csharp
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
                .Effect((EffectContext context, ICourier courier, BookCourier effect) =>
                        courier.Book(effect.Request.Destination, context.Delivery.Id, context.Token),
                    answer: (effect, tracking) => new CourierBooked(effect.Request, tracking),
                    gaveUp: (effect, failure) => new CourierGaveUp(effect.Request, failure.Reason),
                    retry: Retry.Every(TimeSpan.FromSeconds(1), attempts: 3))
                .Effect((EffectContext context, INotifier notifier, NotifyBooking effect) =>
                    notifier.Send(effect.Destination, effect.Tracking, context.Token)));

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
```

## Run the local host

Put this in `Program.cs`. The host uses an in-memory journal, snapshot store, and reminder store for this example. Use persistent stores when the data must survive a process restart.

```csharp
using Akka.Durable;
using Akka.Hosting;
using Akka.Persistence.Hosting;
using FirstEntity;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddDurableEntities();
builder.Services.AddScoped<ICourier, DemoCourier>();
builder.Services.AddScoped<INotifier, ConsoleNotifier>();
builder.Services.AddAkka("shipping", akka => akka
    .WithInMemoryJournal()
    .WithInMemorySnapshotStore()
    .WithDurableEntityReminders(reminders => reminders.WithInMemoryStorage())
    .WithCustomSerializer(ShipmentSerializer.CreateSerializerDetails)
    .WithDurableEntity(Shipment.Definition));

using var host = builder.Build();
await host.StartAsync();
try
{
    var shipments = host.Services.GetRequiredService<IDurableEntityRefs<ShipmentCommand, ShipmentState, ShipmentEvent>>();
    var shipment = shipments.Get(new EntityId("shipment-42"));
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
    var reply = await shipment.Ask(new BookShipment("Oslo"), timeout.Token);
    Console.WriteLine(reply.Tracking ?? reply.Error);
    shipment.Tell(new ClearBooking());
    await shipment.WaitForStateAsync(state => state.Tracking is null, timeout.Token);
}
finally
{
    await host.StopAsync();
}

sealed class DemoCourier : ICourier
{
    public Task<string> Book(string destination, string deliveryId, CancellationToken cancellationToken) =>
        Task.FromResult($"tracking-{deliveryId}");
}

sealed class ConsoleNotifier : INotifier
{
    public Task Send(string destination, string tracking, CancellationToken cancellationToken)
    {
        Console.WriteLine($"Booked shipment to {destination} as {tracking}");
        return Task.CompletedTask;
    }
}
```

Run `dotnet run` from the console project. The program asks for a booking, tells the entity to clear it, and waits for the cleared state before it stops.

## Test the decisions and the host

Create an xUnit v3 project and reference the console project. Add `Aaron.Akka.Durable.TestKit.Xunit` for the hosted test below. It includes `Aaron.Akka.Durable.TestKit` for the decision tests. See [Testing entities](testing.md).

The table test gives the scenario the event that the entity has already saved by the time the courier answers.

```csharp
using Akka.Durable;
using Akka.Durable.TestKit;
using Xunit;

namespace FirstEntity.Tests;

public sealed class ShipmentDecisionTests
{
    public static TheoryData<string?> CourierOutcomes => new()
    {
        new TheoryDataRow<string?>("TRK-1") { TestDisplayName = "Courier answers" },
        new TheoryDataRow<string?>((string?)null) { TestDisplayName = "Courier gives up" },
    };

    [Theory]
    [MemberData(nameof(CourierOutcomes))]
    public void Booking_settles(string? tracking)
    {
        var request = new BookShipment("Oslo");
        var scenario = DeciderScenario.For(Shipment.Definition);
        var issued = scenario.When(request)
            .ThenPersisted(new BookingStarted())
            .SingleEffect<BookCourier>();

        var started = scenario.Given(new BookingStarted());
        if (tracking is not null)
        {
            started.WhenAnswered(issued, tracking)
                .ThenPersisted(new BookingSucceeded(tracking))
                .ThenReplied(request, new BookingReply(tracking))
                .Issue(new NotifyBooking("Oslo", tracking));
        }
        else
        {
            started.WhenWorkGaveUp(issued, WorkGiveUpReason.RetriesExhausted)
                .ThenPersisted(new BookingFailed())
                .ThenReplied(request, new BookingReply(Error: "RetriesExhausted"));
        }
    }
}
```

The hosted test holds the first courier request open. It sends a second request before releasing the first one.

```csharp
using Akka.Durable;
using Akka.Durable.TestKit;
using Akka.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace FirstEntity.Tests;

public sealed class ShipmentHostedTests(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    private readonly ControlledCourier _courier = new();
    private readonly RecordingNotifier _notifier = new();

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services)
    {
        services.AddSingleton<ICourier>(_courier);
        services.AddSingleton<INotifier>(_notifier);
    }

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider) =>
        builder.WithCustomSerializer(ShipmentSerializer.CreateSerializerDetails)
            .WithDurableEntity(Shipment.Definition);

    [Fact]
    public async Task A_second_request_does_not_book_twice()
    {
        var shipment = EntityRef<ShipmentCommand>("shipment-42");
        var request = new BookShipment("Oslo");
        var ct = AskCancellation();

        var first = shipment.Ask(request, ct);
        await _courier.Started.Task.WaitAsync(ct);

        Assert.Equal(new BookingReply(Error: "Booking is in progress"), await shipment.Ask(request, ct));
        Assert.Equal(1, _courier.Calls);

        _courier.Tracking.SetResult("TRK-1");
        Assert.Equal(new BookingReply("TRK-1"), await first);
        Assert.Equal(new NotifyBooking("Oslo", "TRK-1"), await _notifier.Notification.Task.WaitAsync(ct));
        Assert.Equal(1, _courier.Calls);
    }

    [Fact]
    public async Task Clearing_a_booking_takes_a_tell_and_clears_the_tracking_number()
    {
        _courier.Tracking.SetResult("TRK-1");
        var shipment = DurableEntityRef<ShipmentCommand, ShipmentState, ShipmentEvent>("shipment-clear");
        var ct = AskCancellation();
        Assert.Equal(new BookingReply("TRK-1"), await shipment.Ask(new BookShipment("Oslo"), ct));

        shipment.Tell(new ClearBooking());

        var cleared = await shipment.WaitForStateAsync(state => state.Tracking is null, ct);
        Assert.Equal(new ShipmentState(), cleared.State);
    }

    private sealed class ControlledCourier : ICourier
    {
        private int _calls;
        public int Calls => Volatile.Read(ref _calls);
        public TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<string> Tracking { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<string> Book(string destination, string deliveryId, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _calls);
            Started.TrySetResult();
            return Tracking.Task.WaitAsync(cancellationToken);
        }
    }

    private sealed class RecordingNotifier : INotifier
    {
        public TaskCompletionSource<NotifyBooking> Notification { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Send(string destination, string tracking, CancellationToken cancellationToken)
        {
            Notification.TrySetResult(new NotifyBooking(destination, tracking));
            return Task.CompletedTask;
        }
    }
}
```

The solution builds the [console sample](../samples/FirstEntity/) and runs the [sample tests](../samples/FirstEntity.Tests/).
