// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Akka.Reminders;
using Akka.Serialization.V2;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed partial class DurableAwaitSpecs
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Plain_calls_and_handles_share_answers_and_retry_identity_in_both_directions(bool toHandle)
    {
        var before = toHandle ? PlainCardCharge.Definition : RacedCardCharge.Definition;
        var after = toHandle ? RacedCardCharge.Definition : PlainCardCharge.Definition;
        WorkDelivery first = default;
        await JournalFixture.CaptureAsync(_path, async (database, ct) =>
        {
            var service = new AwaitPriceService(Task.FromResult(17))
            {
                Answer = id => id == RetryingCharge.Value
                    ? Task.FromException<int>(new InvalidOperationException("provider unavailable")) : Task.FromResult(17),
            };
            var reminders = new SwitchableReminderStorage();
            using var writer = await Host(before, service, database, reminders: reminders);
            var past = Card(writer, before, PastCharge);
            await past.Start(Invoice(PastCharge.Value), ct);
            await Until(past, WorkflowRunState.Running, step: 2);

            var retrying = Card(writer, before, RetryingCharge);
            await retrying.Start(Invoice(RetryingCharge.Value), ct);
            var writes = toHandle ? 2 : 3; // Attempt wake, backoff wake, and the handle wait's deadline if present.
            var pending = await Until(retrying, WorkflowRunState.Running, step: 1,
                until: _ => reminders.Writes(RetryingCharge.Value) == writes);
            Assert.Empty(pending.History);
            Assert.Equal([PastCharge.Value, RetryingCharge.Value], service.Requests);
            first = service.Deliveries.Last();
            Assert.Equal(1, first.Attempt);
            await writer.StopAsync(ct);
        }, Ct);

        await JournalFixture.RecoverAsync(_path, async (database, ct) =>
        {
            var service = new AwaitPriceService(Task.FromResult(23));
            using var reader = await Host(after, service, database);
            var past = Card(reader, after, PastCharge);
            await past.Signal(new AwaitVoid("settled", "billing"), "past-settled", ct);
            Assert.Equal("charged/17/settled", await past.WaitForOutcome(ct));
            Assert.Empty(service.Deliveries);

            var retrying = Card(reader, after, RetryingCharge);
            await Until(retrying, WorkflowRunState.Running, step: 1, until: status => status.NextWake.HasValue);
            var client = SystemOf(reader).ReminderClient().CreateClient(after.Name.Value, RetryingCharge.Value);
            var wake = Assert.Single((await client.ListRemindersAsync(ct)).Reminders, item => item.Key.Name == "durable-run-1");
            wake.Deliver(SystemOf(reader));
            await Until(retrying, WorkflowRunState.Running, step: 2);
            await retrying.Signal(new AwaitVoid("settled", "billing"), "retry-settled", ct);
            Assert.Equal("charged/23/settled", await retrying.WaitForOutcome(ct));
            Assert.Equal(first with { Attempt = 2 }, Assert.Single(service.Deliveries));
            Assert.Collection((await retrying.GetStatusAsync(ct)).History,
                answer => { Assert.Equal(1, answer.Step); Assert.Equal(23, answer.ReadAnswer()); },
                signal => { Assert.Equal(2, signal.Step); Assert.Equal("retry-settled", signal.SignalId); });
            await reader.StopAsync(ct);
        }, Ct);
    }

    [Fact]
    public async Task A_deadline_leaves_the_call_running_and_its_later_answer_replays_on_the_call_step()
    {
        var answer = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var service = new AwaitPriceService(answer.Task);
        var input = new AwaitInvoice(Id.Value, ReviewAt: DateTimeOffset.UtcNow.AddMinutes(5));
        using var host = await Host(RewaitingCardCharge.Definition, service);
        var run = Card(host, RewaitingCardCharge.Definition, Id);
        await run.Start(input, Ct);
        await service.Called.Task.WaitAsync(Ct);
        var client = SystemOf(host).ReminderClient().CreateClient(RewaitingCardCharge.Definition.Name.Value, Id.Value);
        var deadline = Assert.Single((await client.ListRemindersAsync(Ct)).Reminders,
            item => item.Key.Name == "durable-run-2-wait-call-1");
        deadline.Deliver(SystemOf(host));
        var waiting = await Until(run, WorkflowRunState.Running, step: 1, until: status => status.History.Length == 1);
        var expired = Assert.Single(waiting.History);
        Assert.Equal(2, expired.Step);
        Assert.Equal(WorkflowAnswerKind.Deadline, expired.AnswerKind);
        Assert.Equal(input.ReviewAt, expired.At);
        Assert.Equal("durable-run-1", Assert.Single((await client.ListRemindersAsync(Ct)).Reminders).Key.Name);

        answer.SetResult(17);
        await Until(run, WorkflowRunState.Running, step: 3);
        await run.Signal(new AwaitVoid("settled", "billing"), "settle", Ct);
        Assert.Equal("charged/17/settled", await run.WaitForOutcome(Ct));
        Assert.Equal([WorkflowAnswerKind.Value, WorkflowAnswerKind.Deadline, WorkflowAnswerKind.Signal],
            (await run.GetStatusAsync(Ct)).History.Select(step => step.AnswerKind));
        Assert.Single(service.Deliveries);
        Assert.Empty((await client.ListRemindersAsync(Ct)).Reminders);
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task A_plain_reader_parks_at_the_handle_wait_even_when_its_call_answered()
    {
        await JournalFixture.CaptureAsync(_path, async (database, ct) =>
        {
            var answer = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
            var service = new AwaitPriceService(answer.Task);
            using var writer = await Host(RewaitingCardCharge.Definition, service, database);
            var run = Card(writer, RewaitingCardCharge.Definition, Id);
            await run.Start(Invoice(Id.Value), ct);
            await service.Called.Task.WaitAsync(ct);
            await run.Signal(new AwaitVoid("reviewed", "billing"), "review", ct);
            answer.SetResult(17);
            var recorded = await Until(run, WorkflowRunState.Running, step: 3);
            Assert.Equal([WorkflowAnswerKind.Value, WorkflowAnswerKind.Signal], recorded.History.Select(step => step.AnswerKind));
            Assert.Equal("review", recorded.History[1].SignalId);
            await writer.StopAsync(ct);
        }, Ct);

        await JournalFixture.RecoverAsync(_path, async (database, ct) =>
        {
            var service = new AwaitPriceService(Task.FromResult(23));
            using var reader = await Host(PlainCardCharge.Definition, service, database);
            var run = Card(reader, PlainCardCharge.Definition, Id);
            var parked = await Until(run, WorkflowRunState.Parked, step: 2);
            Assert.Contains("WaitCall", parked.Error);
            Assert.Equal("review", parked.History[1].SignalId);
            Assert.Empty(service.Deliveries);
            await reader.StopAsync(ct);
        }, Ct);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Completion_stops_a_waited_handle_and_nacks_a_refused_removal(bool refuseRemoval)
    {
        var answer = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var service = new AwaitPriceService(answer.Task);
        var reminders = new SwitchableReminderStorage { RefuseRemovalOf = refuseRemoval ? "durable-run-1" : null };
        var events = new Observations();
        using (var writer = await Host(FinishingCardCharge.Definition, service, reminders: reminders,
                   configure: services => services.AddSingleton(events).AddDurableObserver<RecordingObserver>()))
        {
            var run = Card(writer, FinishingCardCharge.Definition, Id);
            await run.Start(Invoice(Id.Value), Ct);
            await service.Called.Task.WaitAsync(Ct);
            if (refuseRemoval)
            {
                var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    run.Signal(new AwaitVoid("done", "billing"), "done", Ct));
                Assert.Contains("Unable to remove reminder durable-run-1", error.Message);
                var parked = await Until(run, WorkflowRunState.Parked, step: 1);
                Assert.Null(parked.Outcome);
                Assert.Equal(1, reminders.FailedRemovals);
                Assert.DoesNotContain(events.Events, e => e.Event is RunFinished or RunStepChange);
            }
            else
            {
                Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new AwaitVoid("done", "billing"), "done", Ct));
                Assert.Equal("done", await run.WaitForOutcome(Ct));
                var stop = Assert.Single(events.Events, e => e.Event is RunStepChange { Kind: RunStepChange.StopCall, Step: 1 });
                Assert.True(stop.SequenceNr < Assert.Single(events.Events, e => e.Event is RunFinished).SequenceNr);
            }

            var signal = Assert.Single((await run.GetStatusAsync(Ct)).History);
            Assert.Equal(2, signal.Step);
            Assert.Equal("done", signal.SignalId);
            Assert.DoesNotContain(events.Events, e => e.Event is RunWake);
            var client = SystemOf(writer).ReminderClient().CreateClient(FinishingCardCharge.Definition.Name.Value, Id.Value);
            var left = (await client.ListRemindersAsync(Ct)).Reminders;
            if (refuseRemoval) Assert.Equal("durable-run-1", Assert.Single(left).Key.Name);
            else Assert.Empty(left);
            await writer.StopAsync(Ct);
        }

        // A new activation can complete the failed stop after the storage accepts removals again.
        reminders.RefuseRemovalOf = null;
        var restarted = new AwaitPriceService(Task.FromResult(99));
        using var reader = await Host(FinishingCardCharge.Definition, restarted, reminders: reminders);
        var recovered = Card(reader, FinishingCardCharge.Definition, Id);
        Assert.Equal("done", await recovered.WaitForOutcome(Ct));
        Assert.Empty(restarted.Deliveries);
        Assert.Empty((await SystemOf(reader).ReminderClient().CreateClient(FinishingCardCharge.Definition.Name.Value, Id.Value)
            .ListRemindersAsync(Ct)).Reminders);
        await reader.StopAsync(Ct);
    }

    [Fact]
    public async Task Waiting_on_a_stopped_handle_fails_at_the_calls_step()
    {
        var service = new AwaitPriceService(new TaskCompletionSource<int>().Task);
        using var host = await Host(WaitAfterStop.Definition, service);
        var run = Card(host, WaitAfterStop.Definition, Id);
        await run.Start(Invoice(Id.Value), Ct);
        await service.Called.Task.WaitAsync(Ct);
        var error = await Assert.ThrowsAsync<WorkflowStepException>(() =>
            run.Signal(new AwaitVoid("stop", "billing"), "stop", Ct));
        Assert.Equal(1, error.Step);
        Assert.Contains("handle at step 1 was stopped", error.Message);
        var parked = await Until(run, WorkflowRunState.Parked, step: 1);
        Assert.Null(parked.NextWake);
        Assert.Single(service.Deliveries);
        await host.StopAsync(Ct);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Completion_rejects_a_handle_that_was_never_waited_on(bool stopped)
    {
        var service = new AwaitPriceService(new TaskCompletionSource<int>().Task);
        using var host = await Host(UnusedCardCharge.Definition, service);
        var run = Card(host, UnusedCardCharge.Definition, Id);
        await run.Start(new AwaitInvoice(Id.Value, Version: stopped ? 1 : 0), Ct);
        var error = await Assert.ThrowsAsync<WorkflowStepException>(() =>
            run.Signal(new AwaitVoid("closed", "billing"), "closed", Ct));
        Assert.Equal(1, error.Step);
        Assert.Contains("awaited ctx.Wait(handle)", error.Message);
        var parked = await Until(run, WorkflowRunState.Parked, step: 1);
        Assert.Null(parked.Outcome);
        Assert.Equal("closed", Assert.Single(parked.History).SignalId);
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task The_invoice_holds_a_decline_while_starting_the_charge_and_a_later_success_prevents_a_failure_report()
    {
        var start = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var charges = new AwaitPriceService(start.Task);
        var reports = new InvoiceFailureReports((_, _) => Task.CompletedTask);
        using var host = await Host(PlainCardCharge.Definition, charges, hostMain: false,
            more: builder => builder.WithDurableWorkflow(StartInvoiceCharge.Definition),
            configure: services => services.AddSingleton<IInvoiceFailureReports>(reports));
        var run = StartInvoiceCharge.Definition.Ref(SystemOf(host), Id);
        await run.Start(Invoice(Id.Value), Ct);
        await charges.Called.Task.WaitAsync(Ct);
        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new CardDeclined("card declined"), "declined", Ct));
        var declined = await run.GetStatusAsync(Ct);
        Assert.Equal("declined", Assert.Single(declined.History).SignalId);
        Assert.Equal(WorkflowRunState.Running, declined.State);
        Assert.Empty(reports.Deliveries);

        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new CardPaid(), "paid", Ct));
        Assert.Equal(["declined", "paid"], (await run.GetStatusAsync(Ct)).ConsumedSignals);
        Assert.Empty(reports.Deliveries);
        start.SetResult(17);

        Assert.Equal("paid", await run.WaitForOutcome(Ct));
        Assert.Empty(reports.Deliveries);
        Assert.Single(charges.Deliveries);
        Assert.Collection((await run.GetStatusAsync(Ct)).History,
            saved => { Assert.Equal(1, saved.Step); Assert.Equal(17, saved.ReadAnswer()); },
            saved => { Assert.Equal(2, saved.Step); Assert.Equal("declined", saved.SignalId); },
            saved => { Assert.Equal(3, saved.Step); Assert.Equal("paid", saved.SignalId); });
        await host.StopAsync(Ct);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_invoice_reacts_to_success_in_report_backoff_and_only_a_final_report_keeps_retrying(bool final)
    {
        var sent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reports = new InvoiceFailureReports((delivery, ct) => delivery.Attempt == 1
            ? Task.FromException(new InvalidOperationException("billing unavailable")) : sent.Task.WaitAsync(ct));
        var reminders = new SwitchableReminderStorage();
        using var host = await Host(PlainCardCharge.Definition, new AwaitPriceService(Task.FromResult(17)), hostMain: false,
            reminders: reminders, more: builder => builder.WithDurableWorkflow(ReportInvoiceFailure.Definition),
            configure: services => services.AddSingleton<IInvoiceFailureReports>(reports));
        var system = SystemOf(host);
        var run = ReportInvoiceFailure.Definition.Ref(system, Id);
        await run.Start(new AwaitInvoice(Id.Value, Version: final ? 1 : 0), Ct);
        await run.WaitForStatusAsync(status => status is { State: WorkflowRunState.Running, Step: 1 }
            && reminders.Writes(Id.Value) == 2, Ct);

        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new CardPaid(), "paid", Ct));
        var reacted = await run.GetStatusAsync(Ct);
        var consumed = Assert.Single(reacted.History);
        Assert.Equal(2, consumed.Step);
        Assert.Equal("paid", consumed.SignalId);
        var first = Assert.Single(reports.Deliveries);
        var client = system.ReminderClient().CreateClient(ReportInvoiceFailure.Definition.Name.Value, Id.Value);
        var wakes = (await client.ListRemindersAsync(Ct)).Reminders;
        if (final)
        {
            Assert.Equal(WorkflowRunState.Running, reacted.State);
            Assert.Single(wakes).Deliver(system);
            var retry = await reports.Retry.Task.WaitAsync(Ct);
            Assert.Equal(first with { Attempt = 2 }, retry);
            Assert.Equal(WorkflowRunState.Running, (await run.GetStatusAsync(Ct)).State);
            sent.SetResult();
        }
        else
        {
            Assert.Equal(WorkflowRunState.Finished, reacted.State);
            Assert.Empty(wakes);
            Assert.Single(reports.Deliveries);
        }

        Assert.Equal("paid", await run.WaitForOutcome(Ct));
        var finished = await run.GetStatusAsync(Ct);
        Assert.Equal(final ? [WorkflowAnswerKind.Value, WorkflowAnswerKind.Signal] : new[] { WorkflowAnswerKind.Signal },
            finished.History.Select(step => step.AnswerKind));
        Assert.Empty((await client.ListRemindersAsync(Ct)).Reminders);
        await host.StopAsync(Ct);
    }
}

public sealed class RewaitingCardCharge(IInvoiceCharges charges) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<RewaitingCardCharge>("card-charge");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var h = ctx.Start(() => charges.StartCharge(input.Id, Durable.Delivery, Durable.Token), PlainCardCharge.ChargePolicy);
        var result = await ctx.Wait(h, until: input.ReviewAt);
        while (result is WorkflowSignal<AwaitInvoiceSignal> or WorkflowDeadline)
            result = await ctx.Wait(h);
        if (result is not WorkflowCallAnswered<int> answer)
            throw new InvalidOperationException("Expected the charge answer.");
        return ChargeStep.Finished(await ctx.Wait(), answer.Answer);
    }
}

public sealed class FinishingCardCharge(IInvoiceCharges charges) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<FinishingCardCharge>();

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var charge = ctx.Start(() => charges.StartCharge(input.Id, Durable.Delivery, Durable.Token));
        return (await ctx.Wait(charge)) switch
        {
            WorkflowCallAnswered<int> => "charged",
            WorkflowSignal<AwaitInvoiceSignal> signal => signal.Signal switch { AwaitVoid close => close.Reason },
            WorkflowDeadline => "deadline",
        };
    }
}

public sealed class WaitAfterStop(IInvoiceCharges charges) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<WaitAfterStop>();

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var charge = ctx.Start(() => charges.StartCharge(input.Id, Durable.Delivery, Durable.Token));
        await ctx.Wait(charge);
        await charge.Stop();
        await ctx.Wait(charge);
        return "closed";
    }
}

public sealed class UnusedCardCharge(IInvoiceCharges charges) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<UnusedCardCharge>();

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var charge = ctx.Start(() => charges.StartCharge(input.Id, Durable.Delivery, Durable.Token));
        await ctx.Wait();
        if (input.Version == 1) await charge.Stop();
        return "closed";
    }
}

[AkkaSerializable(Manifest = "test-card-declined-v1")]
public sealed record CardDeclined([property: AkkaField(0)] string Reason) : IAwaitInvoiceProtocol;

[AkkaSerializable(Manifest = "test-card-paid-v1", AllowEmpty = true)]
public sealed record CardPaid : IAwaitInvoiceProtocol;

[AkkaSerializable(Manifest = "test-card-payment-signal-v1")]
public readonly union CardPaymentSignal(CardDeclined, CardPaid) : IAwaitInvoiceProtocol;

public interface IInvoiceFailureReports
{
    Task Send(string invoice, string reason, WorkDelivery delivery, CancellationToken cancellation);
}

internal sealed class InvoiceFailureReports(Func<WorkDelivery, CancellationToken, Task> send) : IInvoiceFailureReports
{
    internal System.Collections.Concurrent.ConcurrentQueue<WorkDelivery> Deliveries { get; } = new();
    internal TaskCompletionSource<WorkDelivery> Retry { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public Task Send(string invoice, string reason, WorkDelivery delivery, CancellationToken cancellation)
    {
        Deliveries.Enqueue(delivery);
        if (delivery.Attempt > 1) Retry.TrySetResult(delivery);
        return send(delivery, cancellation);
    }
}

public sealed class StartInvoiceCharge(IInvoiceCharges charges, IInvoiceFailureReports reports)
    : Workflow<AwaitInvoice, CardPaymentSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, CardPaymentSignal, string> Definition = Define<StartInvoiceCharge>();

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<CardPaymentSignal> ctx)
    {
        var charge = ctx.Start(() => charges.StartCharge(input.Id, Durable.Delivery, Durable.Token));
        CardDeclined? decline = null;
        var paid = false;
        while (true)
        {
            var result = await ctx.Wait(charge);
            if (result is WorkflowCallAnswered<int>) break;
            if (result is WorkflowSignal<CardPaymentSignal> signal)
            {
                switch (signal.Signal)
                {
                    case CardDeclined failed: decline = failed; break;
                    case CardPaid: paid = true; break;
                }
            }
        }

        if (paid) return "paid";
        var settled = decline is not null ? (CardPaymentSignal)decline : await ctx.Wait();
        var failure = settled switch { CardPaid => null, CardDeclined declined => declined };
        if (failure is null) return "paid";
        await ctx.Call(() => reports.Send(input.Id, failure.Reason, Durable.Delivery, Durable.Token));
        return "declined";
    }
}

public sealed class ReportInvoiceFailure(IInvoiceFailureReports reports) : Workflow<AwaitInvoice, CardPaymentSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, CardPaymentSignal, string> Definition = Define<ReportInvoiceFailure>();

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<CardPaymentSignal> ctx)
    {
        var report = ctx.Start(() => reports.Send(input.Id, "card declined", Durable.Delivery, Durable.Token),
            PlainCardCharge.ChargePolicy);
        var paid = false;
        while (true)
        {
            switch (await ctx.Wait(report))
            {
                case WorkflowCallAnswered<Akka.Done>:
                    return paid ? "paid" : "reported";
                case WorkflowSignal<CardPaymentSignal> { Signal.Value: CardPaid }:
                    paid = true;
                    if (input.Version == 0)
                    {
                        await report.Stop();
                        return "paid";
                    }
                    break;
                case WorkflowSignal<CardPaymentSignal> { Signal.Value: CardDeclined }:
                case WorkflowDeadline:
                    break;
            }
        }
    }
}
