using System.Threading.Channels;
using Akka.Durable.Steps;
using Akka.Durable.Tests.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Xunit;
using Step = Akka.Durable.Steps.Step<int, string>;

namespace Akka.Durable.Tests.Steps;

public sealed class StepRecoverySpecs
{
    [Fact]
    public async Task A_pending_call_uses_the_new_then_after_restart()
    {
        using var fixture = new StepSqlHost();
        var ct = fixture.Ct;
        var id = new WorkflowId("changed-then");
        var original = new ControlledStepReader();
        var options = EntityOptions.Default with { WorkTimeout = TimeSpan.FromSeconds(3) };

        using (var writer = await fixture.Start((builder, _) => builder.WithStepFlow(OldRule.Definition, options: options),
                   services => services.AddSingleton<IStepReader>(original)))
        {
            var run = OldRule.Definition.At(StepSqlHost.System(writer), id);
            Assert.Equal("read", (await run.StartAsync(17, ct)).Step);
            Assert.Equal(1, (await original.Calls.Reader.ReadAsync(ct)).Delivery.Attempt);
            await writer.StopAsync(ct);
        }

        var revised = new ControlledStepReader();
        using var reader = await fixture.Start((builder, _) => builder.WithStepFlow(NewRule.Definition, options: options),
            services => services.AddSingleton<IStepReader>(revised));
        var recovered = NewRule.Definition.At(StepSqlHost.System(reader), id);
        var state = fixture.State(reader, NewRule.Definition.Name, id.Value);
        Assert.Equal("read", (await recovered.GetStatusAsync(ct)).Step);
        var replay = await revised.Calls.Reader.ReadAsync(ct);
        Assert.Equal(2, replay.Delivery.Attempt);
        Assert.Equal(17, replay.Input); // The new definition's call would pass zero.
        replay.Reply.SetResult(20);
        await state.WaitForStateAsync(s => s.Outcome is not null, ct);
        Assert.Equal("new:20", (await recovered.StartAsync(99, ct)).Outcome);
        Assert.DoesNotContain(EntityMetrics.ReadRecoveryBackoffs(), failure => failure.EntityId == id.Value);
        await reader.StopAsync(ct);
    }

    [Fact]
    public async Task A_removed_step_reports_backoff_and_recovery_works_when_the_name_returns()
    {
        using var fixture = new StepSqlHost();
        var ct = fixture.Ct;
        var id = new WorkflowId("removed-step");
        var definition = ParkedRule.Definition;
        Guid? entry;
        using (var writer = await fixture.Start((builder, _) => builder.WithStepFlow(definition)))
        {
            var run = definition.At(StepSqlHost.System(writer), id);
            var started = await run.StartAsync(7, ct);
            Assert.Equal("parked", started.Step);
            entry = started.EntryId;
            await writer.StopAsync(ct);
        }

        using (var broken = await fixture.Start((builder, _) => builder.WithStepFlow(RemovedRule.Definition)))
        {
            var run = RemovedRule.Definition.At(StepSqlHost.System(broken), id);
            var activation = run.GetStatusAsync(ct);
            var error = await fixture.WaitForBackoff(broken, definition.Name, id.Value);
            Assert.Contains("cannot find step 'parked'", error);
            var rejected = await Assert.ThrowsAsync<InvalidOperationException>(() => run.GetStatusAsync(ct));
            Assert.Contains("recovery backs off", rejected.Message);
            Assert.False(activation.IsCompletedSuccessfully);
            await broken.StopAsync(ct);
        }

        using var restored = await fixture.Start((builder, _) => builder.WithStepFlow(definition));
        var current = definition.At(StepSqlHost.System(restored), id);
        Assert.Equal(entry, (await current.GetStatusAsync(ct)).EntryId);
        var wake = Assert.Single(await fixture.Stored(definition.Name, id.Value));
        wake.Deliver(StepSqlHost.System(restored));
        await fixture.State(restored, definition.Name, id.Value).WaitForStateAsync(s => s.Outcome is not null, ct);
        Assert.Equal("restored", (await current.GetStatusAsync(ct)).Outcome);
        Assert.DoesNotContain(EntityMetrics.ReadRecoveryBackoffs(), failure => failure.EntityId == id.Value);
        await restored.StopAsync(ct);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_retry_once_arrival_is_journaled_before_a_refused_reminder_and_runs_again_without_a_call(bool giveUp)
    {
        using var fixture = new StepSqlHost();
        var ct = fixture.Ct;
        var definition = AnswerToWait.Definition;
        var id = new WorkflowId("answer-to-wait");
        var calls = new ControlledStepReader();
        var firstAttempt = RefuseFirstWait(fixture, definition.Name, id);
        using var host = await fixture.Start((builder, _) => builder.WithStepFlow(definition),
            services => services.AddSingleton<IStepReader>(calls));

        var run = definition.At(StepSqlHost.System(host), id);
        var started = await run.StartAsync(17, ct);
        var (input, delivery, reply) = await calls.Calls.Reader.ReadAsync(ct);
        Assert.Equal(17, input);
        Assert.Equal(1, delivery.Attempt);
        if (giveUp) reply.SetException(new InvalidOperationException("Service unavailable."));
        else reply.SetResult(20);

        var refused = await firstAttempt.Task.WaitAsync(ct);
        Assert.Contains("Step reminder refused once", await fixture.WaitForBackoff(host, definition.Name, id.Value));
        Assert.Equal(["durable-step-started-v1", "durable-step-moved-v1", "durable-stored-call-v2", "durable-step-answered-v1"],
            refused.Journal);
        var state = fixture.State(host, definition.Name, id.Value);
        var recovered = await state.WaitForStateAsync(s => s.Step == "Waiting", ct);
        Assert.Equal(giveUp ? -1 : 20, WorkValues.Decode(recovered.State.Data));
        Assert.NotEqual(started.EntryId, recovered.State.Entry);
        Assert.NotEqual(refused.Entry, recovered.State.Entry);
        Assert.False(calls.Calls.Reader.TryRead(out _));
        Assert.Empty(await state.GetPendingWorkAsync(ct));
        Assert.Equal(["durable-step-started-v1", "durable-step-moved-v1", "durable-stored-call-v2", "durable-step-answered-v1",
            "durable-step-moved-v1", "durable-work-settled-v1"], fixture.Journal(definition.Name, id.Value));
        await host.StopAsync(ct);
    }

    [Fact]
    public async Task A_signal_whose_reminder_is_refused_is_unacknowledged_and_can_be_sent_again()
    {
        using var fixture = new StepSqlHost();
        var ct = fixture.Ct;
        var definition = SignalToWait.Definition;
        var id = new WorkflowId("signal-to-wait");
        using var host = await fixture.Start((builder, _) => builder.WithStepFlow(definition));
        var run = definition.At(StepSqlHost.System(host), id);
        var started = await run.StartAsync(17, ct);
        var firstAttempt = RefuseFirstWait(fixture, definition.Name, id);
        using var firstSend = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var attempt = run.SignalAsync("signal-1", 20, firstSend.Token);
        var refused = await firstAttempt.Task.WaitAsync(ct);
        Assert.Contains("Step reminder refused once", await fixture.WaitForBackoff(host, definition.Name, id.Value));
        Assert.Equal(["durable-step-started-v1", "durable-step-moved-v1"], refused.Journal);
        Assert.False(attempt.IsCompleted);
        await firstSend.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => attempt);

        var state = fixture.State(host, definition.Name, id.Value);
        var afterFailure = await state.WaitForStateAsync(s => s.Step == "Ready", ct);
        Assert.Equal(started.EntryId, afterFailure.State.Entry);
        Assert.Equal(StepSignalStatus.Accepted, await run.SignalAsync("signal-1", 20, ct));
        Assert.Equal(StepSignalStatus.Duplicate, await run.SignalAsync("signal-1", 20, ct));
        Assert.Equal("Waiting", (await run.GetStatusAsync(ct)).Step);
        Assert.Equal(["durable-step-started-v1", "durable-step-moved-v1", "durable-step-moved-v1"],
            fixture.Journal(definition.Name, id.Value));
        await host.StopAsync(ct);
    }

    [Fact]
    public async Task A_reminder_left_by_a_failed_move_cannot_wake_the_next_entry()
    {
        using var fixture = new StepSqlHost();
        var ct = fixture.Ct;
        var definition = SignalToWait.Definition;
        var id = new WorkflowId("stray-wake");
        using var host = await fixture.Start((builder, _) => builder.WithStepFlow(definition));
        var system = StepSqlHost.System(host);
        var run = definition.At(system, id);
        var started = await run.StartAsync(17, ct);
        fixture.SetRejectMoves(true);
        using var firstSend = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var attempt = run.SignalAsync("signal-1", 20, firstSend.Token);
        Assert.Contains("Step move refused", await fixture.WaitForBackoff(host, definition.Name, id.Value));
        Assert.Equal(["durable-step-started-v1", "durable-step-moved-v1"], fixture.Journal(definition.Name, id.Value));
        var stray = Assert.Single(await fixture.Stored(definition.Name, id.Value),
            row => row.Message is WakeStepRun wake && wake.Entry != started.EntryId);
        await firstSend.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => attempt);

        fixture.SetRejectMoves(false);
        var state = fixture.State(host, definition.Name, id.Value);
        await state.WaitForStateAsync(s => s.Step == "Ready", ct);
        Assert.Equal(StepSignalStatus.Accepted, await run.SignalAsync("signal-1", 20, ct));
        var waiting = await run.GetStatusAsync(ct);
        Assert.Equal("Waiting", waiting.Step);
        Assert.NotEqual(((WakeStepRun)stray.Message).Entry, waiting.EntryId);
        stray.Deliver(system);
        Assert.Equal(waiting, await run.GetStatusAsync(ct));
        var expected = Assert.Single(await fixture.Stored(definition.Name, id.Value),
            row => row.Message is WakeStepRun wake && wake.Entry == waiting.EntryId);
        expected.Deliver(system);
        Assert.Equal("20", (await run.WaitForStatusAsync(status => status.Finished, ct)).Outcome);
        await host.StopAsync(ct);
    }

    private static TaskCompletionSource<(Guid Entry, string[] Journal)> RefuseFirstWait(StepSqlHost fixture,
        string flow, WorkflowId id)
    {
        var first = new TaskCompletionSource<(Guid, string[])>(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Reminders.Writing = reminder =>
        {
            if (reminder.Message is WakeStepRun wake && first.TrySetResult((wake.Entry, fixture.Journal(flow, id.Value))))
                throw new InvalidOperationException("Step reminder refused once.");
        };
        return first;
    }

    private static class OldRule
    {
        internal static readonly StepFlow<int, string> Definition = Flow.Define("step-update", (int n) => Go.To(Read, n));

        [Durable("read")]
        private static Step Read() => Step.Call((IStepReader s, int n) => s.Read(n, Durable.Delivery, Durable.Token))
            .Then((_, answer) => Go.Finish($"old:{answer}"));
    }

    private static class NewRule
    {
        internal static readonly StepFlow<int, string> Definition = Flow.Define("step-update", (int n) => Go.To(Read, n));

        [Durable("read")]
        private static Step Read() => Step.Call((IStepReader s, int _) => s.Read(0, Durable.Delivery, Durable.Token))
            .Then((_, answer) => Go.Finish($"new:{answer}"));
    }

    private static class ParkedRule
    {
        internal static readonly StepFlow<int, string> Definition = Flow.Define("step-removed", (int n) => Go.To(Parked, n));

        [Durable("parked")]
        private static Step Parked() => Step.WaitUntil((_, ctx) => ctx.Now.AddHours(1)).Then(_ => Go.Finish("restored"));
    }

    private static class RemovedRule
    {
        internal static readonly StepFlow<int, string> Definition = Flow.Define("step-removed", (int n) => Go.To(Replacement, n));

        private static Step Replacement() => Step.WaitUntil((_, ctx) => ctx.Now.AddHours(1)).Then(_ => Go.Finish("replacement"));
    }

    private static class AnswerToWait
    {
        internal static readonly StepFlow<int, string> Definition = Flow.Define("step-answer-order", (int n) => Go.To(Read, n));

        private static Step Read() => Step
            .Call((IStepReader s, int n) => s.Read(n, Durable.Delivery, Durable.Token), Retry.Once,
                gaveUp: (_, reason, _) => Go.To(Waiting, reason == WorkGiveUpReason.RetriesExhausted ? -1 : -2))
            .Then((_, answer) => Go.To(Waiting, answer));

        private static Step Waiting() => Step.WaitUntil((_, ctx) => ctx.Now.AddHours(1)).Then(n => Go.Finish(n.ToString()));
    }

    private static class SignalToWait
    {
        internal static readonly StepFlow<int, string> Definition = Flow.Define("step-signal-order", (int n) => Go.To(Ready, n))
            .InEveryStep(on => on.Ignore<int>());

        private static Step Ready() => Step.WaitUntil((_, ctx) => ctx.Now.AddHours(2)).Then(_ => Go.Finish("expired"))
            .On<int>((_, n) => Go.To(Waiting, n));

        private static Step Waiting() => Step.WaitUntil((_, ctx) => ctx.Now.AddHours(1)).Then(n => Go.Finish(n.ToString()));
    }

    public interface IStepReader
    {
        Task<int> Read(int input, WorkDelivery delivery, CancellationToken ct);
    }

    private sealed class ControlledStepReader : IStepReader
    {
        public Channel<(int Input, WorkDelivery Delivery, TaskCompletionSource<int> Reply)> Calls { get; } =
            Channel.CreateUnbounded<(int, WorkDelivery, TaskCompletionSource<int>)>();

        public async Task<int> Read(int input, WorkDelivery delivery, CancellationToken ct)
        {
            var reply = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
            await Calls.Writer.WriteAsync((input, delivery, reply), ct);
            return await reply.Task.WaitAsync(ct);
        }
    }
}
