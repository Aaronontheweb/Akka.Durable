using Akka.Actor;
using Akka.Cluster.Sharding;
using Akka.Durable.Tests.Fixtures.Checkouts;
using Akka.Reminders;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class WorkflowJournalSpecs(ITestOutputHelper output) : CheckoutWorkflowKit(output)
{
    private static readonly DateTimeOffset At = DateTimeOffset.UnixEpoch.AddDays(1);
    private static readonly PlaceOrder Order = new("o1", 4200);

    private T RoundTrip<T>(T message) where T : notnull
    {
        var serialization = Sys.Serialization;
        var serializer = serialization.FindSerializerFor(message);
        return Assert.IsType<T>(serialization.Deserialize(serializer.ToBinary(message), serializer.Identifier,
            Akka.Serialization.Serialization.ManifestFor(serializer, message)));
    }

    [Fact]
    public void Start_and_signal_payloads_survive_sharding_transport()
    {
        var parent = new RunParent("parent", "p1", 2);
        var start = new RunStart(Order, parent);
        var signal = new RunSignal("void", (CheckoutSignal)new CancelRequested("duplicate", "billing"));
        Assert.Equal(start, RoundTrip(new ShardingEnvelope(Order.Order, start)).Message);
        Assert.Equal(signal, RoundTrip(new ShardingEnvelope(Order.Order, signal)).Message);
    }

    [Fact]
    public void Finish_replies_and_reads_preserve_the_outcome_union_and_step_answers()
    {
        var finished = new RunFinished((CheckoutOutcome)new OrderPlaced("charge"), At);
        Assert.Equal(new RunStartReply(false, finished), RoundTrip(new RunStartReply(false, finished)));
        var answer = new StoredWorkflowStep(1, new WorkflowStepKey("Call", "cards", "charge", "() => cards.Charge()"),
            WorkflowAnswerKind.Value, At: At).WithAnswer((CheckoutFact)new Charged("charge"));
        var status = new RunInspection(WorkflowRunState.Finished, finished, null, null, null, null, null, [answer]);
        var received = RoundTrip(new EntityStateReply(status, 4));
        var inspection = Assert.IsType<RunInspection>(received.State);
        Assert.Equal(4, received.SequenceNr);
        Assert.Equal(status.Finished, inspection.Finished);
        Assert.Equal(answer, Assert.Single(inspection.History));
    }

    [Fact]
    public void The_inbox_and_its_consumed_signal_id_use_the_same_typed_payload()
    {
        var held = new RunSignalHeld("void", (CheckoutSignal)new CancelRequested("duplicate", "billing"));
        Assert.Equal(held, RoundTrip(held));
        var step = new StoredWorkflowStep(2, new WorkflowStepKey("Wait"), WorkflowAnswerKind.Signal,
            SignalId: held.Id, At: At).WithAnswer(held.Signal);
        Assert.Equal(step, RoundTrip(step));
    }

    [Fact]
    public void Attempts_and_child_outcomes_preserve_identity_and_delivery_data()
    {
        var key = new WorkflowStepKey("Call", "gateway", "charge", "() => gateway.Charge()");
        var attempt = new RunAttempt(4, key, 2, At);
        var failure = new RunAttemptFailed(4, 2, At.AddSeconds(1), "timeout");
        var child = new RunChildFinished("child", "c1", 2, (CheckoutOutcome)new OrderFailed("declined"));
        Assert.Equal(attempt, RoundTrip(attempt));
        Assert.Equal(failure, RoundTrip(failure));
        Assert.Equal(child, RoundTrip(child));
        Assert.Equal(RunChildAck.Instance, RoundTrip(RunChildAck.Instance));
    }

    [Theory]
    [InlineData(WorkflowSignalStatus.Accepted)]
    [InlineData(WorkflowSignalStatus.NotStarted)]
    [InlineData(WorkflowSignalStatus.Closed)]
    [InlineData(WorkflowSignalStatus.Duplicate)]
    public void Signal_replies_round_trip(WorkflowSignalStatus status) =>
        Assert.Equal(new RunSignalReply(status), RoundTrip(new RunSignalReply(status)));

    [Fact]
    public async Task Reading_a_run_with_an_incompatible_outcome_names_both_types()
    {
        var started = new RunStarted(Order, null);
        var finished = new RunFinished(WorkValues.Encode("wrong outcome")!, At);
        var writer = Sys.ActorOf(Props.Create(() => new JournalScript("workflow/checkouts/invalid-outcome")));
        writer.Tell(new JournalScript.Append([started, finished]), TestActor);
        await ExpectMsgAsync<JournalScript.Done>(cancellationToken: TestCancellation);
        Watch(writer);
        writer.Tell(PoisonPill.Instance);
        await ExpectTerminatedAsync(writer, cancellationToken: TestCancellation);

        var error = await Assert.ThrowsAsync<InvalidCastException>(() => CheckoutRef("invalid-outcome").GetStatusAsync(AskCancellation()));
        Assert.Contains(typeof(string).FullName!, error.Message);
        Assert.Contains(typeof(CheckoutOutcome).FullName!, error.Message);
    }

    [Fact]
    public void The_wake_carries_its_step_and_date_in_a_reminder_envelope()
    {
        var wake = new RunWake(3, At);
        var message = new ReminderEnvelope(new ReminderEntity("checkout", "c1"), new ReminderKey("durable-run-3"),
            At, ReminderDeadline.Infinite, wake);
        var received = RoundTrip(new ShardingEnvelope("c1", message));
        var envelope = Assert.IsAssignableFrom<ReminderEnvelope>(received.Message);
        Assert.Equal(wake, envelope.Message);
        Assert.Equal(At, envelope.DueTimeUtc);
    }
}
