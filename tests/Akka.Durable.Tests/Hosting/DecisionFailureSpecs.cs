using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Akka.Durable.Tests.Fixtures;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class DecisionFailureSpecs(ITestOutputHelper output) : CounterHostingSpec(output)
{
    private int _outcomeCalls;
    private int _answerCalls;
    private int _giveUpCalls;
    private readonly ConcurrentQueue<WorkDelivery> _deliveries = new();

    protected override ShardedHosting? Sharding => null;

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services)
    {
        base.ConfigureTestServices(context, services);
        services.AddScoped<IComputeService>(provider => new FailingCompute(provider.GetRequiredService<ComputeService>(), _deliveries));
    }

    protected override EntityDefinition<CounterState, CounterCommand, CounterEvent> Definition =>
        Counter.CreateDefinition(effects: effects => effects
            .Effect((EffectContext context, IComputeService service, Compute effect) => service.Compute(effect.Request, context.Delivery, context.Token),
                answer: (effect, answer) =>
                {
                    if (effect.Request.By == 8 && ++_answerCalls <= 2) throw new SwitchExpressionException();
                    return new Computed(effect.Request, answer);
                },
                gaveUp: (effect, failure) =>
                {
                    if (effect.Request.By == 9 && ++_giveUpCalls <= 2) throw new SwitchExpressionException();
                    return new ComputeGaveUp(effect.Request, failure.Reason.ToString(), failure.Delivery.Attempt);
                },
                retry: Retry.Every(TimeSpan.FromMilliseconds(200), attempts: 3)), registerCompute: false) with
        {
            Options = EntityOptions.Default with { WorkTimeout = TimeSpan.FromSeconds(5) },
            Decide = (state, command, ctx) => command is Increment { By: -1 }
                ? throw new SwitchExpressionException()
                : Counter.Decide(state, command, ctx),
            OnOutcome = (state, outcome, ctx) => outcome switch
            {
                Computed { Request.By: 5 } => throw new SwitchExpressionException(),
                Computed { Request.By: 6 } => ctx.Unhandled(),
                Computed { Request.By: 7 } when ++_outcomeCalls <= 2 => throw new SwitchExpressionException(),
                Computed { Request.By: 10 } when _deliveries.Count == 1 => throw new SwitchExpressionException(),
                _ => Counter.OnOutcome(state, outcome, ctx),
            },
        };

    [Theory]
    [InlineData("OnOutcome throws", 7)]
    [InlineData("answer mapper throws", 8)]
    public async Task A_failed_callback_retries_the_outcome_without_calling_the_service(string failureCase, int amount)
    {
        var entity = DurableCounterRef("held-answer");
        var request = new IncrementViaService(amount, Wait: true);
        var ask = entity.Ask(request, TestCancellation);
        var issued = await entity.WaitForStateAsync(state => state.Pending == request, AskCancellation());

        Gate.Open();
        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            ask.WaitAsync(TimeSpan.FromSeconds(3), TestCancellation));
        Assert.IsType<SwitchExpressionException>(failure.InnerException);
        Assert.Equal(issued, await entity.GetStateAsync(AskCancellation()));

        await entity.Ask(new Increment(1), AskCancellation());
        var settled = await entity.WaitForStateAsync(state => state.Pending is null, AskCancellation(TimeSpan.FromSeconds(12)));
        Assert.True(settled.State.Count == amount * 2 + 1, failureCase);
        // One intervening event, one outcome event and one settlement. No attempt records.
        Assert.Equal(issued.SequenceNr + 3, settled.SequenceNr);
        Assert.Empty(await entity.GetPendingWorkAsync(AskCancellation()));
        Assert.Equal(1, Recorder.Entries.Count(e => e == $"compute:{amount}"));
    }

    [Fact]
    public async Task A_failed_give_up_mapper_retries_the_give_up_after_the_service_budget_is_spent()
    {
        var entity = DurableCounterRef("held-give-up");
        var ask = entity.Ask(new IncrementViaService(9, Wait: false), TestCancellation);
        // The three service calls and the first mapper failure must fit before the recovery wake.
        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            ask.WaitAsync(TimeSpan.FromSeconds(5), TestCancellation));
        Assert.Contains("gaveUp mapper failed", failure.Message);
        var before = await entity.GetStateAsync(AskCancellation());
        Assert.NotNull(before.State.Pending);
        Assert.Equal(4, before.SequenceNr);

        var settled = await entity.WaitForStateAsync(state => state.Pending is null, AskCancellation());
        Assert.Equal(0, settled.State.Count);
        Assert.Equal(before.SequenceNr + 2, settled.SequenceNr);
        Assert.Empty(await entity.GetPendingWorkAsync(AskCancellation()));
        Assert.Equal([1, 2, 3], _deliveries.Select(delivery => delivery.Attempt));
    }

    [Fact]
    public async Task Passivation_with_a_held_answer_repeats_the_delivery_after_recovery()
    {
        var entity = DurableCounterRef("passivate-held-answer");
        var ask = entity.Ask(new IncrementViaService(10, Wait: false), TestCancellation);
        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            ask.WaitAsync(TimeSpan.FromSeconds(5), TestCancellation));
        Assert.Contains("OnOutcome failed", failure.Message);

        await entity.Ask(new Shutdown(), AskCancellation());
        var settled = await entity.WaitForStateAsync(state => state.Pending is null, AskCancellation());
        Assert.Equal(20, settled.State.Count);
        Assert.Equal([1, 2], _deliveries.Select(delivery => delivery.Attempt));
        Assert.Single(_deliveries.Select(delivery => delivery.Id).Distinct());
    }

    private sealed class FailingCompute(ComputeService service, ConcurrentQueue<WorkDelivery> deliveries) : IComputeService
    {
        public async Task<int> Compute(IncrementViaService request, WorkDelivery delivery, CancellationToken cancellationToken)
        {
            deliveries.Enqueue(delivery);
            var result = await service.Compute(request, delivery, cancellationToken);
            if (request.By == 9)
                throw new InvalidOperationException("Service unavailable.");
            return result;
        }
    }

    [Fact]
    public async Task A_throw_in_Decide_fails_the_ask_without_journaling()
    {
        var entity = DurableCounterRef("bad-command");
        var before = await entity.GetStateAsync(AskCancellation());

        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            entity.Ask(new Increment(-1), TestCancellation).WaitAsync(TimeSpan.FromSeconds(3), TestCancellation));

        Assert.Contains("Entity [counter/bad-command] Decide failed", failure.Message);
        Assert.IsType<SwitchExpressionException>(failure.InnerException);
        Assert.Equal(before, await entity.GetStateAsync(AskCancellation()));
        await entity.Ask(new Increment(1), AskCancellation());
        Assert.Equal(1, await CountOf(entity));
    }

    [Theory]
    [InlineData("outcome throws", 5)]
    [InlineData("outcome is unhandled", 6)]
    public async Task A_failed_outcome_fails_the_ask_and_keeps_the_work_pending(string failureCase, int amount)
    {
        var entity = DurableCounterRef("bad-outcome");
        var request = new IncrementViaService(amount, Wait: true);
        var ask = entity.Ask(request, TestCancellation);
        var issued = await entity.WaitForStateAsync(state => state.Pending == request, AskCancellation());
        Assert.Equal(2, issued.SequenceNr);

        Gate.Open();
        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            ask.WaitAsync(TimeSpan.FromSeconds(3), TestCancellation));

        Assert.Contains("Entity [counter/bad-outcome] OnOutcome failed", failure.Message);
        if (failureCase == "outcome throws")
            Assert.IsType<SwitchExpressionException>(failure.InnerException);
        else
            Assert.Contains("OnOutcome did not handle Computed", failure.Message);
        Assert.Equal(issued, await entity.GetStateAsync(AskCancellation()));
        Assert.Equal(nameof(Compute), Assert.Single(await entity.GetPendingWorkAsync(AskCancellation())).Operation);
        await entity.Ask(new Increment(1), AskCancellation());
        Assert.Equal(1, await CountOf(entity));
    }
}
