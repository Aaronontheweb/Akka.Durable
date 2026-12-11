// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using Akka.Actor;
using Akka.Durable.TestKit;
using Akka.Persistence.Journal;
using Akka.Reminders;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed partial class DurableAwaitSpecs
{
    private static readonly WorkflowId PastCharge = new("past-charge");
    private static readonly WorkflowId RetryingCharge = new("retrying-charge");
    private static AwaitInvoice Invoice(string id) => new(id, ReviewAt: DateTimeOffset.UtcNow.AddDays(1));

    [Fact]
    public async Task Adding_a_handle_keeps_the_old_answer_and_allows_stopping_an_old_retry_and_awaiting_a_new_call()
    {
        await JournalFixture.CaptureAsync(_path, async (database, ct) =>
        {
            var failed = Task.FromException<int>(new InvalidOperationException("provider unavailable"));
            var service = new AwaitPriceService(Task.FromResult(17))
            {
                Answer = id => id == RetryingCharge.Value ? failed : Task.FromResult(17),
            };
            var reminders = new SwitchableReminderStorage();
            using var writer = await Host(PlainCardCharge.Definition, service, database, reminders: reminders);
            var past = Card(writer, PlainCardCharge.Definition, PastCharge);
            await past.Start(Invoice(PastCharge.Value), ct);
            Assert.Equal(17, Assert.Single((await Until(past, WorkflowRunState.Running, step: 2)).History).ReadAnswer());

            var retrying = Card(writer, PlainCardCharge.Definition, RetryingCharge);
            await retrying.Start(Invoice(RetryingCharge.Value), ct);
            // Initial recovery wake, then the wake for the failed attempt's backoff.
            await Until(retrying, WorkflowRunState.Running, step: 1, until: _ => reminders.Writes(RetryingCharge.Value) == 2);
            Assert.Empty((await retrying.GetStatusAsync(ct)).History);
            Assert.Equal([PastCharge.Value, RetryingCharge.Value], service.Requests);
            await writer.StopAsync(ct);
        }, Ct);

        await JournalFixture.RecoverAsync(_path, async (database, ct) =>
        {
            var answer = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
            var service = new AwaitPriceService(answer.Task);
            using var reader = await Host(RacedCardCharge.Definition, service, database);
            var past = Card(reader, RacedCardCharge.Definition, PastCharge);
            await past.Signal(new AwaitVoid("settled", "billing"), "after-charge", ct);
            Assert.Equal("charged/17/settled", await past.WaitForOutcome(ct));
            Assert.Equal([WorkflowAnswerKind.Value, WorkflowAnswerKind.Signal],
                (await past.GetStatusAsync(ct)).History.Select(step => step.AnswerKind));

            var retrying = Card(reader, RacedCardCharge.Definition, RetryingCharge);
            await retrying.Signal(new AwaitVoid("duplicate", "billing"), "cancel", ct);
            var stopped = await Until(retrying, WorkflowRunState.Running, step: 3);
            var consumed = Assert.Single(stopped.History);
            Assert.Equal(2, consumed.Step);
            Assert.Equal(WorkflowAnswerKind.Signal, consumed.AnswerKind);
            await retrying.Signal(new AwaitVoid("settled", "billing"), "after-cancel", ct);
            Assert.Equal("cancelled/duplicate/settled", await retrying.WaitForOutcome(ct));
            Assert.Empty(service.Deliveries);

            var fresh = Card(reader, RacedCardCharge.Definition, new WorkflowId("fresh"));
            await fresh.Start(Invoice("fresh"), ct);
            await service.Called.Task.WaitAsync(ct);
            answer.SetResult(23);
            await Until(fresh, WorkflowRunState.Running, step: 2);
            await fresh.Signal(new AwaitVoid("settled", "billing"), "after-fresh", ct);
            Assert.Equal("charged/23/settled", await fresh.WaitForOutcome(ct));
            Assert.Equal("fresh", Assert.Single(service.Requests));
            Assert.Equal([1, 2], (await fresh.GetStatusAsync(ct)).History.Select(step => step.Step));
            await reader.StopAsync(ct);
        }, Ct);
    }

    [Fact]
    public async Task A_renamed_operation_parks_both_runs_and_an_adapter_or_a_single_acceptance_releases_them()
    {
        var ids = new[] { new WorkflowId("invoice-a"), new WorkflowId("invoice-b") };
        await JournalFixture.CaptureAsync(_path, async (database, ct) =>
        {
            var service = new AwaitPriceService(Task.FromResult(17));
            using var writer = await Host(InvoiceChargeOriginal.Definition, service, database);
            foreach (var id in ids)
            {
                var run = Card(writer, InvoiceChargeOriginal.Definition, id);
                await run.Start(Invoice(id.Value), ct);
                await Until(run, WorkflowRunState.Running, step: 2);
            }
            Assert.Equal(2, service.Deliveries.Count);
            await writer.StopAsync(ct);
        }, Ct);

        await JournalFixture.RecoverAsync(_path, async (database, ct) =>
        {
            var service = new AwaitPriceService(Task.FromResult(99));
            using (var reader = await Host(InvoiceChargeRenamed.Definition, service, database))
            {
                foreach (var id in ids)
                {
                    var parked = await Until(Card(reader, InvoiceChargeRenamed.Definition, id), WorkflowRunState.Parked, step: 1);
                    Assert.Contains(RenameChargeKey.Old, parked.Error);
                    Assert.Contains(RenameChargeKey.New, parked.Error);
                    Assert.Contains(".StartCharge ", parked.Error);
                    Assert.Contains(".StartChargeV2 ", parked.Error);
                }

                var first = Card(reader, InvoiceChargeRenamed.Definition, ids[0]);
                var proposed = (await first.GetStatusAsync(ct)).Operation!;
                await Assert.ThrowsAsync<InvalidOperationException>(() => first.AcceptStepKeyAsync(2, proposed, ct));
                await Assert.ThrowsAsync<InvalidOperationException>(() => first.AcceptStepKeyAsync(1, proposed with { Operation = "other" }, ct));
                await first.AcceptStepKeyAsync(1, proposed, ct);
                await first.AcceptStepKeyAsync(1, proposed with { Expression = "different diagnostic text" }, ct);
                Assert.Equal(2, (await first.GetStatusAsync(ct)).Step);
                Assert.Equal(WorkflowRunState.Parked,
                    (await Card(reader, InvoiceChargeRenamed.Definition, ids[1]).GetStatusAsync(ct)).State);
                await reader.StopAsync(ct);
            }

            using var restarted = await Host(InvoiceChargeRenamed.Definition, service, database);
            var accepted = Card(restarted, InvoiceChargeRenamed.Definition, ids[0]);
            Assert.Equal(2, (await accepted.GetStatusAsync(ct)).Step);
            await accepted.Signal(new AwaitVoid("settled", "billing"), "settle", ct);
            Assert.Equal("charged/17/settled", await accepted.WaitForOutcome(ct));
            Assert.Equal(RenameChargeKey.Old, (await accepted.GetStatusAsync(ct)).History[0].Key.Expression);
            Assert.Equal(WorkflowRunState.Parked,
                (await Card(restarted, InvoiceChargeRenamed.Definition, ids[1]).GetStatusAsync(ct)).State);
            Assert.Empty(service.Deliveries);
            await restarted.StopAsync(ct);
        }, Ct);

        await JournalFixture.RecoverAsync(_path, async (database, ct) =>
        {
            var service = new AwaitPriceService(Task.FromResult(99));
            using var reader = await Host(InvoiceChargeRenamed.Definition, service, database, adaptChargeKey: true);
            foreach (var id in ids)
            {
                var run = Card(reader, InvoiceChargeRenamed.Definition, id);
                await run.Signal(new AwaitVoid("settled", "billing"), "settle", ct);
                Assert.Equal("charged/17/settled", await run.WaitForOutcome(ct));
                Assert.Equal(RenameChargeKey.New, (await run.GetStatusAsync(ct)).History[0].Key.Expression);
            }
            Assert.Empty(service.Deliveries);
            await reader.StopAsync(ct);
        }, Ct);
    }

    [Theory]
    [InlineData(0, false, false, false)]
    [InlineData(1, false, true, false)]
    [InlineData(2, true, false, false)]
    [InlineData(3, true, true, false)]
    [InlineData(2, true, false, true)]
    [InlineData(3, true, true, true)]
    public async Task A_local_rename_or_lambda_reformat_replays_from_sqlite(int version, bool pinned, bool reformatted, bool legacyPinnedKey)
    {
        var input = Invoice(Id.Value) with { Version = version };
        var service = new AwaitPriceService(Task.FromResult(17));
        WorkflowStepKey recorded;
        using (var writer = await Host(InvoiceChargeOriginal.Definition, service, legacyPinnedKey: legacyPinnedKey))
        {
            var run = Card(writer, InvoiceChargeOriginal.Definition, Id);
            await run.Start(input, Ct);
            recorded = Assert.Single((await Until(run, WorkflowRunState.Running, step: 2)).History).Key;
            Assert.Contains("(invoiceNumber, Durable.Delivery, Durable.Token)", recorded.Expression);
            Assert.Equal(pinned, recorded.Target is null);
            await writer.StopAsync(Ct);
        }

        var newService = new AwaitPriceService(Task.FromResult(99));
        using var reader = await Host(InvoiceChargeSourceEdit.Definition, newService);
        var recovered = Card(reader, InvoiceChargeSourceEdit.Definition, Id);
        var expected = legacyPinnedKey ? recorded with { Target = WorkflowIdentity.TypeName(typeof(IInvoiceCharges)) } : recorded;
        Assert.Equal(expected, Assert.Single((await Until(recovered, WorkflowRunState.Running, step: 2)).History).Key);
        Assert.Equal(WorkflowSignalStatus.Accepted,
            await recovered.Signal(new AwaitVoid("settled", "billing"), "settle", Ct));
        Assert.Equal("charged/17/settled", await recovered.WaitForOutcome(Ct));
        Assert.Empty(newService.Deliveries);

        // A fresh run exposes the reader's actual captured expression.
        var fresh = Card(reader, InvoiceChargeSourceEdit.Definition, new WorkflowId("fresh"));
        await fresh.Start(input, Ct);
        var current = Assert.Single((await Until(fresh, WorkflowRunState.Running, step: 2)).History).Key;
        Assert.NotEqual(recorded.Expression, current.Expression);
        Assert.Contains(reformatted ? "invoiceNumber" : "invoiceId", current.Expression);
        Assert.Equal(reformatted, current.Expression!.Contains('\n'));
        Assert.Equal(recorded.Operation, current.Operation);
        Assert.Single(newService.Deliveries);
        await reader.StopAsync(Ct);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_parked_run_acknowledges_a_signal_once_and_consumes_it_after_release(bool acceptKey)
    {
        using (var writer = await Host(InvoiceChargeOriginal.Definition, new AwaitPriceService(Task.FromResult(17))))
        {
            var run = Card(writer, InvoiceChargeOriginal.Definition, Id);
            await run.Start(Invoice(Id.Value), Ct);
            await Until(run, WorkflowRunState.Running, step: 2);
            await writer.StopAsync(Ct);
        }

        var service = new AwaitPriceService(Task.FromResult(99));
        var signal = new AwaitVoid("first", "billing");
        var duplicate = new AwaitVoid("duplicate", "billing");
        using (var reader = await Host(InvoiceChargeRenamed.Definition, service))
        {
            var run = Card(reader, InvoiceChargeRenamed.Definition, Id);
            var before = await run.WaitForStatusAsync(s => s.State == WorkflowRunState.Parked, Ct);
            Assert.IsType<AlreadyParked>((await run.Start(Invoice("ignored"), Ct)).Value);
            Assert.Equal(WorkflowSignalStatus.Parked, await run.Signal(signal, "settle", Ct));
            Assert.Equal(WorkflowSignalStatus.Parked, await run.Signal(duplicate, "settle", Ct));
            var after = await run.WaitForStatusAsync(s => s.State == WorkflowRunState.Parked, Ct);
            Assert.Equal(before.SequenceNr + 1, after.SequenceNr);
            Assert.Empty(after.State.ConsumedSignals);
            await reader.StopAsync(Ct);
        }

        var definition = acceptKey ? InvoiceChargeRenamed.Definition : InvoiceChargeOriginal.Definition;
        using var restarted = await Host(definition, service);
        var released = Card(restarted, definition, Id);
        if (acceptKey)
        {
            var parked = await released.WaitForStatusAsync(s => s.State == WorkflowRunState.Parked, Ct);
            Assert.Equal(WorkflowSignalStatus.Parked, await released.Signal(duplicate, "settle", Ct));
            Assert.Equal(parked.SequenceNr, (await released.WaitForStatusAsync(s => s.State == WorkflowRunState.Parked, Ct)).SequenceNr);
            await released.AcceptStepKeyAsync(1, parked.State.Operation!, Ct);
        }
        Assert.Equal("charged/17/first", await released.WaitForOutcome(Ct));
        Assert.Equal(["settle"], (await released.GetStatusAsync(Ct)).ConsumedSignals);
        Assert.Equal(WorkflowSignalStatus.Duplicate, await released.Signal(duplicate, "settle", Ct));
        Assert.Empty(service.Deliveries);
        await restarted.StopAsync(Ct);
    }

    [Theory]
    [InlineData(WorkflowAnswerKind.Value)]
    [InlineData(WorkflowAnswerKind.Signal)]
    [InlineData(WorkflowAnswerKind.Deadline)]
    public async Task Removing_a_handle_parks_runs_that_stopped_the_call(WorkflowAnswerKind winner)
    {
        var providerAnswer = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var service = new AwaitPriceService(providerAnswer.Task);
        using (var writer = await Host(RacedCardCharge.Definition, service))
        {
            var run = Card(writer, RacedCardCharge.Definition, Id);
            var input = winner == WorkflowAnswerKind.Deadline ? new AwaitInvoice(Id.Value) : Invoice(Id.Value);
            await run.Start(input, Ct);
            if (winner == WorkflowAnswerKind.Signal)
                await run.Signal(new AwaitVoid("duplicate", "operator"), "cancel", Ct);
            else if (winner == WorkflowAnswerKind.Value)
                providerAnswer.SetResult(17);
            var recorded = await Until(run, WorkflowRunState.Running, step: winner == WorkflowAnswerKind.Value ? 2 : 3);
            var answer = Assert.Single(recorded.History);
            Assert.Equal(winner, answer.AnswerKind);
            Assert.Equal(winner == WorkflowAnswerKind.Value ? 1 : 2, answer.Step);
            await writer.StopAsync(Ct);
        }

        var readerService = new AwaitPriceService(Task.FromResult(99));
        using var reader = await Host(PlainCardCharge.Definition, readerService);
        var recovered = Card(reader, PlainCardCharge.Definition, Id);
        if (winner == WorkflowAnswerKind.Value)
        {
            await recovered.Signal(new AwaitVoid("settled", "billing"), "settle", Ct);
            Assert.Equal("charged/17/settled", await recovered.WaitForOutcome(Ct));
        }
        else
        {
            var parked = await Until(recovered, WorkflowRunState.Parked, step: 1);
            Assert.Contains("step 1 was stopped", parked.Error);
        }
        Assert.Empty(readerService.Deliveries);
        await reader.StopAsync(Ct);
    }

    [Fact]
    public async Task Accepting_the_new_call_key_cannot_change_its_recorded_answer_type()
    {
        using (var writer = await Host(InvoiceChargeOriginal.Definition, new AwaitPriceService(Task.FromResult(17))))
        {
            var run = Card(writer, InvoiceChargeOriginal.Definition, Id);
            await run.Start(Invoice(Id.Value), Ct);
            await Until(run, WorkflowRunState.Running, step: 2);
            await writer.StopAsync(Ct);
        }

        var service = new AwaitPriceService(Task.FromResult(99));
        using var reader = await Host(InvoiceChargeRetyped.Definition, service);
        var recovered = Card(reader, InvoiceChargeRetyped.Definition, Id);
        var mismatch = await Until(recovered, WorkflowRunState.Parked, step: 1);
        Assert.Contains(".StartCharge ", mismatch.Error);
        Assert.Contains("System.Boolean", mismatch.Error);
        Assert.Contains("System.Int32", mismatch.Error);
        Assert.Contains("System.String", mismatch.Error);
        await recovered.AcceptStepKeyAsync(1, mismatch.Operation!, Ct);
        var parked = await Until(recovered, WorkflowRunState.Parked, step: 1);
        Assert.Contains("System.Int32", parked.Error);
        Assert.Contains("expected System.String", parked.Error);
        Assert.Equal(17, Assert.Single(parked.History).ReadAnswer());
        Assert.Empty(service.Deliveries);
        await reader.StopAsync(Ct);
    }

    [Theory]
    [InlineData("operation", "step kind", "FutureStep")]
    [InlineData("answer", "answer kind", "100")]
    [InlineData("change", "step change", "FutureChange")]
    [InlineData("call-signal", "answer kind", "CallSignal")]
    [InlineData("call-deadline", "answer kind", "CallDeadline")]
    public async Task An_unrecognized_writer_kind_parks_the_reader_at_the_steps_number(string future, string diagnostic, string name)
    {
        await JournalFixture.CaptureAsync(_path, async (database, ct) =>
        {
            using var host = await Host(PlainCardCharge.Definition, new AwaitPriceService(Task.FromResult(17)), database);
            var writer = SystemOf(host).ActorOf(Props.Create(() => new JournalScript($"workflow/card-charge/{Id.Value}")));
            var key = new WorkflowStepKey("Call", Expression: "future");
            object newer = future switch
            {
                "operation" => new StoredWorkflowStep(1, key with { Kind = "FutureStep" }, WorkflowAnswerKind.Value),
                "answer" => new StoredWorkflowStep(1, key, (WorkflowAnswerKind)100),
                "change" => new RunStepChange(1, "FutureChange", key),
                "call-signal" => new StoredWorkflowStep(1, key, (WorkflowAnswerKind)5, SignalId: "old")
                    .WithAnswer((AwaitInvoiceSignal)new AwaitVoid("obsolete", "billing")),
                "call-deadline" => new StoredWorkflowStep(1, key, (WorkflowAnswerKind)6),
                string invalid => throw new ArgumentException(invalid),
            };
            await writer.Ask<JournalScript.Done>(new JournalScript.Append([new RunStarted(Invoice(Id.Value), null), newer,
                new RunFinished(WorkValues.Encode("future outcome")!, DateTimeOffset.UtcNow)]), ct);
            await host.StopAsync(ct);
        }, Ct);

        await JournalFixture.RecoverAsync(_path, async (database, ct) =>
        {
            var service = new AwaitPriceService(Task.FromResult(17));
            using var reader = await Host(PlainCardCharge.Definition, service, database);
            var run = Card(reader, PlainCardCharge.Definition, Id);
            var parked = await run.GetStatusAsync(ct);
            Assert.Equal(WorkflowRunState.Parked, parked.State);
            Assert.Equal(1, parked.Step);
            Assert.Contains($"unknown {diagnostic} '{name}'", parked.Error);
            Assert.Null(parked.Outcome);
            Assert.Empty(service.Deliveries);
            await reader.StopAsync(ct);
        }, Ct);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_changed_deadline_uses_the_stored_date_until_a_missing_reminder_is_recreated(bool keepReminder)
    {
        var reminders = new SwitchableReminderStorage();
        var input = new AwaitInvoice(Id.Value, ReviewAt: DateTimeOffset.UtcNow.AddMinutes(5));
        var old = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        using (var writer = await Host(RacedCardCharge.Definition, new AwaitPriceService(old.Task), reminders: reminders))
        {
            var run = Card(writer, RacedCardCharge.Definition, Id);
            await run.Start(input, Ct);
            Assert.Equal(input.ReviewAt, (await run.GetStatusAsync(Ct)).NextWake);
            await writer.StopAsync(Ct);
        }

        var service = new AwaitPriceService(old.Task);
        using var reader = await Host(LaterRacedCardCharge.Definition, service, reminders: keepReminder ? reminders : null);
        var recovered = Card(reader, LaterRacedCardCharge.Definition, Id);
        var waiting = await Until(recovered, WorkflowRunState.Running, step: 1, until: s => s.NextWake.HasValue);
        var expected = keepReminder ? input.ReviewAt : input.ReviewAt.AddMinutes(5);
        Assert.Equal(expected, waiting.NextWake);
        var stored = (await SystemOf(reader).ReminderClient().CreateClient("card-charge", Id.Value).ListRemindersAsync(Ct)).Reminders;
        var deadline = Assert.Single(stored, item => item.Key.Name == "durable-run-2-wait-call-1");
        Assert.Equal(expected, deadline.When);
        deadline.Deliver(SystemOf(reader));
        Assert.Equal($"deadline/{expected.UtcTicks}", await recovered.WaitForOutcome(Ct));
        var step = Assert.Single((await recovered.GetStatusAsync(Ct)).History);
        Assert.Equal(expected, step.At);
        Assert.Equal(2, step.Step);
        Assert.Equal(WorkflowAnswerKind.Deadline, step.AnswerKind);
        await reader.StopAsync(Ct);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_explicit_stop_drops_a_late_answer_and_nacks_if_the_wake_cannot_be_removed(bool refuseRemoval)
    {
        var answer = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var service = new AwaitPriceService(answer.Task);
        var reminders = new SwitchableReminderStorage { RefuseRemovalOf = refuseRemoval ? "durable-run-1" : null };
        using var host = await Host(RacedCardCharge.Definition, service, reminders: reminders);
        var run = Card(host, RacedCardCharge.Definition, Id);
        await run.Start(Invoice(Id.Value), Ct);
        await service.Called.Task.WaitAsync(Ct);
        var client = SystemOf(host).ReminderClient().CreateClient("card-charge", Id.Value);
        Assert.Equal(2, (await client.ListRemindersAsync(Ct)).Reminders.Count);

        if (refuseRemoval)
        {
            var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                run.Signal(new AwaitVoid("cancelled", "billing"), "cancel", Ct));
            Assert.Contains("Unable to remove reminder durable-run-1", error.Message);
            Assert.Equal(1, reminders.FailedRemovals);
            var left = Assert.Single((await client.ListRemindersAsync(Ct)).Reminders);
            left.Deliver(SystemOf(host));
            answer.SetResult(99);
            var parked = await run.GetStatusAsync(Ct);
            Assert.Equal(WorkflowRunState.Parked, parked.State);
            Assert.Equal(WorkflowAnswerKind.Signal, Assert.Single(parked.History).AnswerKind);
            Assert.Null(parked.Outcome);
        }
        else
        {
            await run.Signal(new AwaitVoid("cancelled", "billing"), "cancel", Ct);
            var waiting = await Until(run, WorkflowRunState.Running, step: 3);
            Assert.Equal(WorkflowAnswerKind.Signal, Assert.Single(waiting.History).AnswerKind);
            Assert.Null(waiting.NextWake);
            Assert.Empty((await client.ListRemindersAsync(Ct)).Reminders);

            answer.SetResult(99);
            await run.Signal(new AwaitVoid("settled", "billing"), "settle", Ct);
            Assert.Equal("cancelled/cancelled/settled", await run.WaitForOutcome(Ct));
            var finished = await run.GetStatusAsync(Ct);
            Assert.Equal(["cancel", "settle"], finished.ConsumedSignals);
            Assert.Equal([WorkflowAnswerKind.Signal, WorkflowAnswerKind.Signal], finished.History.Select(step => step.AnswerKind));
            Assert.Equal([2, 3], finished.History.Select(step => step.Step));
        }
        Assert.Single(service.Deliveries);
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task A_bounded_raced_call_returns_the_mapped_give_up_as_its_answer()
    {
        var service = new AwaitPriceService(Task.FromException<int>(new InvalidOperationException("provider unavailable")));
        using var host = await Host(BoundedRacedCardCharge.Definition, service);
        var run = Card(host, BoundedRacedCardCharge.Definition, Id);
        await run.Start(Invoice(Id.Value), Ct);
        Assert.Equal("-1", await run.WaitForOutcome(Ct));
        var step = Assert.Single((await run.GetStatusAsync(Ct)).History);
        Assert.Equal(WorkflowAnswerKind.GaveUp, step.AnswerKind);
        Assert.Equal(1, step.Attempts);
        Assert.Equal("provider unavailable", step.ReadAnswer());
        Assert.Single(service.Deliveries);
        await host.StopAsync(Ct);
    }

    [Fact]
    public async Task A_refused_race_deadline_nacks_before_dispatch()
    {
        var service = new AwaitPriceService(Task.FromResult(17));
        var reminders = new SwitchableReminderStorage { Failing = true };
        using var host = await Host(RacedCardCharge.Definition, service, reminders: reminders);
        var run = Card(host, RacedCardCharge.Definition, Id);
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => run.Start(Invoice(Id.Value), Ct));
        Assert.Contains("Unable to store reminder", error.Message);
        Assert.Empty(service.Deliveries);
        Assert.Empty((await run.GetStatusAsync(Ct)).History);
        Assert.Equal(1, reminders.FailedWrites);
        await host.StopAsync(Ct);
    }

    private static WorkflowRunRef<AwaitInvoice, AwaitInvoiceSignal, string> Card(IHost host,
        WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> definition, WorkflowId id) => definition.Ref(SystemOf(host), id);

    public sealed class RenameChargeKey : IReadEventAdapter
    {
        public const string Old = "() => charges.StartCharge(invoiceNumber, Durable.Delivery, Durable.Token)";
        public const string New = "() => charges.StartChargeV2(invoiceId, Durable.Delivery, Durable.Token)";

        public IEventSequence FromJournal(object evt, string manifest) => EventSequence.Single(
            evt is StoredWorkflowStep { Key.Kind: "Call" } step
                && step.Key.Operation?.StartsWith(typeof(IInvoiceCharges).FullName + ".StartCharge ", StringComparison.Ordinal) == true
                ? step with { Key = step.Key with
                {
                    Operation = step.Key.Operation.Replace(".StartCharge ", ".StartChargeV2 ", StringComparison.Ordinal),
                    Expression = New,
                } }
                : evt);
    }

    public sealed class LegacyPinnedChargeKey : IWriteEventAdapter
    {
        public string Manifest(object evt) => "";

        public object ToJournal(object evt) =>
            evt is StoredWorkflowStep { Key.Kind: "Call", Key.Target: null } step
                ? step with { Key = step.Key with { Target = WorkflowIdentity.TypeName(typeof(IInvoiceCharges)) } }
                : evt;
    }
}

public interface IInvoiceCharges
{
    Task<int> StartCharge(string invoice, WorkDelivery delivery, CancellationToken cancellationToken);
    Task<string> StartCharge(string invoice, bool asText, WorkDelivery delivery, CancellationToken cancellationToken);
    Task<int> StartChargeV2(string invoice, WorkDelivery delivery, CancellationToken cancellationToken);
    [Durable("start-pinned-charge")]
    Task<int> StartPinnedCharge(string invoice, WorkDelivery delivery, CancellationToken cancellationToken);
}

public sealed class PlainCardCharge(IInvoiceCharges charges) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<PlainCardCharge>("card-charge");
    internal static readonly UnboundedRetry ChargePolicy = Retry.UntilAcknowledged(TimeSpan.FromHours(1), TimeSpan.FromHours(1));

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var charge = await ctx.Call(() => charges.StartCharge(input.Id, Durable.Delivery, Durable.Token), ChargePolicy);
        return ChargeStep.Finished(await ctx.Wait(), charge);
    }
}

public sealed class RacedCardCharge(IInvoiceCharges charges) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<RacedCardCharge>("card-charge");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var h = ctx.Start(() => charges.StartCharge(input.Id, Durable.Delivery, Durable.Token), PlainCardCharge.ChargePolicy);
        var waited = await ctx.Wait(h, until: input.ReviewAt);
        if (waited is WorkflowSignal<AwaitInvoiceSignal> or WorkflowDeadline)
            await h.Stop();
        var result = waited switch
        {
            WorkflowCallAnswered<int> answered => $"charged/{answered.Answer}",
            WorkflowSignal<AwaitInvoiceSignal> stopped => stopped.Signal switch
            {
                AwaitVoid cancel => $"cancelled/{cancel.Reason}",
            },
            WorkflowDeadline => "deadline",
        };
        return (await ctx.Wait()) switch
        {
            AwaitVoid settled => $"{result}/{settled.Reason}",
        };
    }
}

public sealed class InvoiceChargeOriginal(IInvoiceCharges charges) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<InvoiceChargeOriginal>("rename-charge");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var invoiceNumber = input.Id;
        var charge = input.Version >= 2
            ? await ctx.Call(() => charges.StartPinnedCharge(invoiceNumber, Durable.Delivery, Durable.Token))
            : await ctx.Call(() => charges.StartCharge(invoiceNumber, Durable.Delivery, Durable.Token));
        return ChargeStep.Finished(await ctx.Wait(), charge);
    }
}

public sealed class InvoiceChargeRenamed(IInvoiceCharges charges) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<InvoiceChargeRenamed>("rename-charge");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var invoiceId = input.Id;
        var charge = ctx.Start(() => charges.StartChargeV2(invoiceId, Durable.Delivery, Durable.Token));
        var result = await ctx.Wait(charge);
        if (result is WorkflowCallAnswered<int> answer)
            return ChargeStep.Finished(await ctx.Wait(), answer.Answer);
        throw new InvalidOperationException("Expected the recorded answer after renaming the charge key.");
    }
}

public sealed class InvoiceChargeSourceEdit(IInvoiceCharges charges) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition =
        Define<InvoiceChargeSourceEdit>("rename-charge");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var invoiceId = input.Id;
        var invoiceNumber = input.Id;
        var charge = input.Version switch
        {
            0 => await ctx.Call(() => charges.StartCharge(invoiceId, Durable.Delivery, Durable.Token)),
            1 => await ctx.Call(() =>
                charges.StartCharge(invoiceNumber, Durable.Delivery, Durable.Token)),
            2 => await ctx.Call(() => charges.StartPinnedCharge(invoiceId, Durable.Delivery, Durable.Token)),
            3 => await ctx.Call(() =>
                charges.StartPinnedCharge(invoiceNumber, Durable.Delivery, Durable.Token)),
            _ => throw new ArgumentOutOfRangeException(nameof(input)),
        };
        return ChargeStep.Finished(await ctx.Wait(), charge);
    }
}

public sealed class InvoiceChargeRetyped(IInvoiceCharges charges) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<InvoiceChargeRetyped>("rename-charge");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx) =>
        await ctx.Call(() => charges.StartCharge(input.Id, true, Durable.Delivery, Durable.Token));
}

internal static class ChargeStep
{
    internal static string Finished(AwaitInvoiceSignal signal, int charge) => signal switch
    {
        AwaitVoid closed => $"charged/{charge}/{closed.Reason}",
    };
}

public sealed class LaterRacedCardCharge(IInvoiceCharges charges) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<LaterRacedCardCharge>("card-charge");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var h = ctx.Start(() => charges.StartCharge(input.Id, Durable.Delivery, Durable.Token), PlainCardCharge.ChargePolicy);
        return (await ctx.Wait(h, until: input.ReviewAt.AddMinutes(5))) switch
        {
            WorkflowCallAnswered<int> answered => $"charged/{answered.Answer}",
            WorkflowSignal<AwaitInvoiceSignal> => "cancelled",
            WorkflowDeadline deadline => $"deadline/{deadline.At.UtcTicks}",
        };
    }
}

public sealed class BoundedRacedCardCharge(IInvoiceCharges charges) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<BoundedRacedCardCharge>("bounded-card-charge");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var h = ctx.Start(() => charges.StartCharge(input.Id, Durable.Delivery, Durable.Token), Retry.Once,
            gaveUp: failure => -failure.Attempts!.Value);
        return (await ctx.Wait(h)) switch
        {
            WorkflowCallAnswered<int> answered => answered.Answer.ToString(System.Globalization.CultureInfo.InvariantCulture),
            WorkflowSignal<AwaitInvoiceSignal> => "cancelled",
            WorkflowDeadline => "deadline",
        };
    }
}
