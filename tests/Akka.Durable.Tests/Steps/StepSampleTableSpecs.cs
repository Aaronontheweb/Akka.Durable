using Akka.Durable.Steps;
using Xunit;

namespace Akka.Durable.Tests.Steps;

public sealed class StepSampleTableSpecs
{
    [Fact]
    public void Billing_routes_a_refusal_through_the_alert()
    {
        var table = Flow.Test(BillingFlow.Definition);
        var reserved = table.At(BillingFlow.Reserve, new BillingData("invoice")).Answer(17)
            .ShouldMoveTo(BillingFlow.Announce);
        Assert.Equal(17, reserved.Number);
        table.At(BillingFlow.Announce, reserved).Answer().ShouldMoveTo(BillingFlow.Create);
        var refused = table.At(BillingFlow.Create, reserved).Answer("refused").ShouldMoveTo(BillingFlow.Alert);
        table.At(BillingFlow.Alert, refused).Answer().ShouldMoveTo(BillingFlow.Report);
        table.At(BillingFlow.Report, refused).Answer().ShouldFinish("refused");
        table.At(BillingFlow.Create, reserved).Answer("created").ShouldMoveTo(BillingFlow.Report);
    }

    [Theory]
    [InlineData(1, 1)]
    [InlineData(2, 24)]
    public void Card_charge_waits_and_pay_now_or_the_clock_starts_the_next_attempt(int attempt, int hours)
    {
        var table = Flow.Test(CardChargeFlow.Definition);
        var now = DateTimeOffset.UnixEpoch;
        var data = new ChargeData("invoice", attempt);
        var decline = new ChargeDeclined(attempt, "declined");
        var report = table.At(CardChargeFlow.Charge, data, now).Signal(decline).ShouldMoveTo(CardChargeFlow.Report);
        var wait = table.At(CardChargeFlow.Report, report).Answer().ShouldMoveTo(CardChargeFlow.WaitToRetry);
        Assert.Equal(now.AddHours(hours), wait.RetryAt);
        Assert.Equal(attempt + 1, table.At(CardChargeFlow.WaitToRetry, wait).Signal(new PayNow())
            .ShouldMoveTo(CardChargeFlow.Charge).Attempt);
        Assert.Equal(attempt + 1, table.At(CardChargeFlow.WaitToRetry, wait).Answer()
            .ShouldMoveTo(CardChargeFlow.Charge).Attempt);
    }

    [Fact]
    public void Card_charge_holds_same_attempt_declines_and_filters_other_attempts_before_the_override()
    {
        var table = Flow.Test(CardChargeFlow.Definition);
        var data = new ChargeData("invoice", 2, "initial");
        Assert.Equal(data, table.At(CardChargeFlow.Report, data).Signal(new ChargeDeclined(1, "old")).ShouldStay());
        Assert.Equal(data, table.At(CardChargeFlow.Report, data).Signal(new ChargeSucceeded(1)).ShouldStay());
        var held = table.At(CardChargeFlow.Report, data).Signal(new ChargeDeclined(2, "new")).ShouldStay();
        Assert.Equal("new", held.Held?.Reason);
        var next = table.At(CardChargeFlow.Report, held).Answer().ShouldMoveTo(CardChargeFlow.Report);
        Assert.Equal("new", next.Reason);
        Assert.Null(next.Held);
    }

    [Fact]
    public void Card_charge_applies_success_and_cancel_even_in_the_final_report()
    {
        var table = Flow.Test(CardChargeFlow.Definition);
        var data = new ChargeData("invoice", 3);
        table.At(CardChargeFlow.Charge, data).Signal(new ChargeSucceeded(3)).ShouldFinish("paid");
        table.At(CardChargeFlow.WaitToRetry, data).Signal(new CancelCharge()).ShouldFinish("cancelled");
        var paid = table.At(CardChargeFlow.Report, data).Signal(new ChargeSucceeded(3)).ShouldStay();
        table.At(CardChargeFlow.Report, paid).Answer().ShouldFinish("paid");
        table.At(CardChargeFlow.Report, data).Answer().ShouldFinish("declined");
    }
}
