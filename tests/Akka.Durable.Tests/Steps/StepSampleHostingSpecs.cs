using System.Collections.Concurrent;
using System.Threading.Channels;
using Akka.Durable.Steps;
using Akka.Durable.Tests.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Akka.Durable.Tests.Steps;

public sealed class StepSampleHostingSpecs
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Billing_records_five_calls_on_refusal_and_start_returns_the_outcome_after_restart(bool sharded)
    {
        using var fixture = new StepSqlHost();
        var ct = fixture.Ct;
        var id = new WorkflowId("invoice-1");
        var service = new BillingService();

        // Host both definitions together. They share the same input and outcome types.
        using (var host = await fixture.Start((builder, shard) => builder
                   .WithStepFlow(BillingFlow.Definition, shard)
                   .WithStepFlow(CardChargeFlow.Definition, shard),
                   services => services.AddSingleton<IBillingService>(service).AddSingleton<ICardChargeService, CardService>(),
                   sharded))
        {
            var run = BillingFlow.Definition.At(StepSqlHost.System(host), id);
            Assert.Equal("Reserve", (await run.StartAsync(id.Value, ct)).Step);
            var state = fixture.State(host, BillingFlow.Definition.Name, id.Value);
            await state.WaitForStateAsync(s => s.Outcome is not null, ct);
            Assert.Equal("refused", (await run.StartAsync("ignored-input", ct)).Outcome);
            Assert.Empty(await state.GetPendingWorkAsync(ct));
            await host.StopAsync(ct);
        }
        Assert.Equal(["reserve", "announce:17", "create:17", "alert:refused", "report:refused"], service.Calls);
        Assert.DoesNotContain("durable-step-answered-v1", fixture.Journal(BillingFlow.Definition.Name, id.Value));

        using var reader = await fixture.Start((builder, shard) => builder.WithStepFlow(BillingFlow.Definition, shard),
            services => services.AddSingleton<IBillingService>(service), sharded);
        var recovered = BillingFlow.Definition.At(StepSqlHost.System(reader), id);
        var outcome = await recovered.StartAsync("ignored-again", ct);
        Assert.True(outcome.Finished);
        Assert.Equal("refused", outcome.Outcome);
        Assert.Equal(5, service.Calls.Count);
        await reader.StopAsync(ct);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Card_charge_holds_decline_skips_a_wait_and_pays_during_the_final_report(bool sharded)
    {
        using var fixture = new StepSqlHost();
        var ct = fixture.Ct;
        var id = new WorkflowId("charge");
        var service = new CardService();
        using var host = await fixture.Start((builder, shard) => builder.WithStepFlow(CardChargeFlow.Definition, shard),
            services => services.AddSingleton<ICardChargeService>(service), sharded);
        var system = StepSqlHost.System(host);
        var flow = CardChargeFlow.Definition;
        var run = flow.At(system, id);
        var state = fixture.State(host, flow.Name, id.Value);
        Assert.Equal("Charge", (await run.StartAsync(id.Value, ct)).Step);
        var attempt1 = await service.Charges.Reader.ReadAsync(ct);
        Assert.Equal(1, attempt1.Attempt);
        Assert.Equal(StepSignalStatus.Accepted, await run.SignalAsync("declined-1", new ChargeDeclined(1, "first"), ct));
        var firstReport = await service.Reports.Reader.ReadAsync(ct);
        Assert.Equal("first", firstReport.Reason);
        Assert.DoesNotContain(await state.GetPendingWorkAsync(ct), group => group.Operation == $"{typeof(ICardChargeService).FullName}.Charge");
        attempt1.Return.TrySetResult(); // A departed entry can still get an in-flight answer.

        var beforeIgnore = await state.GetStateAsync(ct);
        Assert.Equal(StepSignalStatus.Accepted, await run.SignalAsync("other", new ChargeDeclined(0, "stale"), ct));
        Assert.Equal(beforeIgnore.SequenceNr, (await state.GetStateAsync(ct)).SequenceNr);

        Assert.Equal(StepSignalStatus.Accepted, await run.SignalAsync("held-1", new ChargeDeclined(1, "held"), ct));
        firstReport.Return.SetResult();
        var heldReport = await service.Reports.Reader.ReadAsync(ct);
        Assert.Equal("held", heldReport.Reason);
        Assert.Equal(StepSignalStatus.Duplicate, await run.SignalAsync("held-1", new ChargeDeclined(1, "held"), ct));
        heldReport.Return.SetResult();
        var wait1 = await state.WaitForStateAsync(s => s.Step == "WaitToRetry", ct);
        var wake1 = Assert.Single(await fixture.Stored(flow.Name, id.Value), r => r.Message is WakeStepRun w && w.Entry == wait1.State.Entry);
        var data1 = Assert.IsType<ChargeData>(WorkValues.Decode(wait1.State.Data));
        Assert.Equal(data1.RetryAt, wake1.DueTimeUtc);
        Assert.InRange(wake1.DueTimeUtc, DateTimeOffset.UtcNow.AddMinutes(59), DateTimeOffset.UtcNow.AddHours(1));

        Assert.Equal(StepSignalStatus.Accepted, await run.SignalAsync("pay-now", new PayNow(), ct));
        var attempt2 = await service.Charges.Reader.ReadAsync(ct);
        Assert.Equal(2, attempt2.Attempt);
        wake1.Deliver(system); // This entry has already been left.
        Assert.Equal("Charge", (await run.GetStatusAsync(ct)).Step);

        Assert.Equal(StepSignalStatus.Accepted, await run.SignalAsync("declined-2", new ChargeDeclined(2, "second"), ct));
        attempt2.Return.SetResult();
        (await service.Reports.Reader.ReadAsync(ct)).Return.SetResult();
        var wait2 = await state.WaitForStateAsync(s => s.Step == "WaitToRetry", ct);
        var wake2 = Assert.Single(await fixture.Stored(flow.Name, id.Value), r => r.Message is WakeStepRun w && w.Entry == wait2.State.Entry);
        Assert.NotEqual(wait1.State.Entry, wait2.State.Entry);
        Assert.InRange(wake2.DueTimeUtc, DateTimeOffset.UtcNow.AddHours(24).AddMinutes(-1), DateTimeOffset.UtcNow.AddHours(24));

        wake2.Deliver(system);
        var attempt3 = await service.Charges.Reader.ReadAsync(ct);
        Assert.Equal(3, attempt3.Attempt);
        Assert.Equal(StepSignalStatus.Accepted, await run.SignalAsync("declined-3", new ChargeDeclined(3, "final"), ct));
        attempt3.Return.SetResult();
        var finalReport = await service.Reports.Reader.ReadAsync(ct);
        Assert.Equal(StepSignalStatus.Accepted, await run.SignalAsync("old-payment", new ChargeSucceeded(2), ct));
        Assert.False(Assert.IsType<ChargeData>(WorkValues.Decode((await state.GetStateAsync(ct)).State.Data)).Paid);
        Assert.Equal(StepSignalStatus.Accepted, await run.SignalAsync("paid", new ChargeSucceeded(3), ct));
        Assert.False((await run.GetStatusAsync(ct)).Finished);
        finalReport.Return.SetResult();
        await state.WaitForStateAsync(s => s.Outcome is not null, ct);
        Assert.Equal("paid", (await run.StartAsync(id.Value, ct)).Outcome);
        Assert.Equal(StepSignalStatus.Finished, await run.SignalAsync("late-cancel", new CancelCharge(), ct));
        await host.StopAsync(ct);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task Card_charge_accepts_success_or_cancel_before_the_report(bool sharded, bool cancel)
    {
        using var fixture = new StepSqlHost();
        var ct = fixture.Ct;
        var service = new CardService();
        using var host = await fixture.Start((builder, shard) => builder.WithStepFlow(CardChargeFlow.Definition, shard),
            services => services.AddSingleton<ICardChargeService>(service), sharded);
        var run = CardChargeFlow.Definition.At(StepSqlHost.System(host), new WorkflowId("invoice"));
        await run.StartAsync("invoice", ct);
        var call = await service.Charges.Reader.ReadAsync(ct);
        if (cancel) await run.SignalAsync("cancel", new CancelCharge(), ct);
        else await run.SignalAsync("paid", new ChargeSucceeded(1), ct);
        call.Return.SetResult();
        Assert.Equal(StepSignalStatus.Finished, await run.SignalAsync("late-decline", new ChargeDeclined(1, "late"), ct));
        Assert.Equal(cancel ? "cancelled" : "paid", (await run.StartAsync("invoice", ct)).Outcome);
        Assert.False(service.Reports.Reader.TryRead(out _));
        await host.StopAsync(ct);
    }

    private sealed class BillingService : IBillingService
    {
        public ConcurrentQueue<string> Calls { get; } = new();

        public Task<int> Reserve(string invoice, CancellationToken ct)
        {
            Calls.Enqueue("reserve");
            return Task.FromResult(17);
        }

        public Task Announce(string invoice, int number, CancellationToken ct)
        {
            Calls.Enqueue($"announce:{number}");
            return Task.CompletedTask;
        }

        public Task<string> Create(string invoice, int number, CancellationToken ct)
        {
            Calls.Enqueue($"create:{number}");
            return Task.FromResult("refused");
        }

        public Task Alert(string invoice, string reason, CancellationToken ct)
        {
            Calls.Enqueue($"alert:{reason}");
            return Task.CompletedTask;
        }

        public Task Report(BillingReport report, CancellationToken ct)
        {
            Calls.Enqueue($"report:{report.Result}");
            return Task.CompletedTask;
        }
    }

    public sealed class CardService : ICardChargeService
    {
        public Channel<(int Attempt, TaskCompletionSource Return)> Charges { get; } = Channel.CreateUnbounded<(int, TaskCompletionSource)>();
        public Channel<(string Reason, TaskCompletionSource Return)> Reports { get; } = Channel.CreateUnbounded<(string, TaskCompletionSource)>();

        public async Task Charge(string invoice, int attempt, WorkDelivery delivery, CancellationToken ct)
        {
            var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await Charges.Writer.WriteAsync((attempt, answer), ct);
            await answer.Task.WaitAsync(ct);
        }

        public async Task Report(string invoice, string reason, CancellationToken ct)
        {
            var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await Reports.Writer.WriteAsync((reason, answer), ct);
            await answer.Task.WaitAsync(ct);
        }
    }
}
