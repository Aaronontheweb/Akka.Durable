using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class FailedRequestSpecs(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    private static readonly EntityDefinition<CounterState, CounterCommand, CounterEvent, CounterOutcome> Definition =
        Counter.Definition with
        {
            Options = EntityOptions.Default with { WorkTimeout = TimeSpan.FromSeconds(2) },
            Decide = (state, command, ctx) => command is Increment { By: 0 }
                ? ctx.Fail("increment must be nonzero")
                : Counter.Decide(state, command, ctx),
            OnOutcome = (state, outcome, ctx) => outcome is ComputeGaveUp failure
                ? ctx.Fail(failure.Error ?? failure.Reason)
                : Counter.OnOutcome(state, outcome, ctx),
        };

    protected override bool VerifyMessageSerialization => true;

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services)
    {
        services.AddCounterServices().AddScoped<IComputeService, FailingCompute>();
    }

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider) =>
        StartupProbe.HostCounter(builder, Definition);

    [Theory]
    [InlineData("service throws", false, WorkGiveUpReason.RetriesExhausted)]
    [InlineData("last attempt times out", true, WorkGiveUpReason.OutcomeUnknown)]
    public async Task OnOutcome_fails_the_waiting_asker(string caseName, bool wait, WorkGiveUpReason reason)
    {
        var request = new IncrementViaService(4, wait);
        var entity = DurableEntityRef<CounterCommand, CounterState, CounterEvent>(caseName);

        var failure = await Assert.ThrowsAsync<EntityRequestFailedException>(() => entity.Ask(request, AskCancellation()));
        Assert.Equal(wait ? reason.ToString() : "calculation failed", failure.Reason);
        Assert.Empty(await entity.GetPendingWorkAsync(AskCancellation()));
        Assert.Null((await entity.GetStateAsync(AskCancellation())).State.LastGaveUp);
    }

    [Fact]
    public async Task A_command_fails_its_ask_and_can_also_be_sent_with_tell()
    {
        var entity = DurableEntityRef<CounterCommand, CounterState, CounterEvent>("direct-failure");
        var request = new Increment(0);
        var failure = await Assert.ThrowsAsync<EntityRequestFailedException>(() => entity.Ask(request, AskCancellation()));
        Assert.Equal("increment must be nonzero", failure.Reason);

        entity.Tell(request);
        Assert.Equal(new Accepted(), await entity.Ask(new Increment(1), AskCancellation()));
    }

    [Fact]
    public static void A_scenario_can_check_a_failed_ask_without_a_reply_or_persisted_events()
    {
        var request = new IncrementViaService(4, false);
        var scenario = DeciderScenario.For(Definition);
        var work = scenario.When(request).SingleEffect<Compute>();
        var decision = scenario.Given(new ServiceIncrementStarted(request))
            .WhenWorkGaveUp(work, WorkGiveUpReason.OutcomeUnknown);

        decision.ThenFailed("OutcomeUnknown").ThenFailed(reason => reason.StartsWith("Outcome", StringComparison.Ordinal))
            .ThenNothingPersisted().ThenEffects().ThenNoWork();
        Assert.Throws<DurableTestException>(() => decision.ThenReplied(request, new Accepted()));
        var failure = Assert.Throws<DurableTestException>(() => decision.ThenFailed("RetriesExhausted"));
        Assert.Contains("RetriesExhausted", failure.Message);
        Assert.Contains("OutcomeUnknown", failure.Message);
    }

    private sealed class FailingCompute : IComputeService
    {
        public Task<int> Compute(IncrementViaService request, WorkDelivery delivery, CancellationToken cancellationToken) =>
            request.Wait
                ? new TaskCompletionSource<int>().Task.WaitAsync(cancellationToken)
                : Task.FromException<int>(new InvalidOperationException("calculation failed"));
    }
}
