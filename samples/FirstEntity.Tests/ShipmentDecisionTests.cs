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

    [Fact]
    public void Booking_with_no_destination_fails_the_ask() =>
        DeciderScenario.For(Shipment.Definition).When(new BookShipment(""))
            .ThenFailed("Destination is required.").ThenNothingPersisted().ThenNoWork();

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
