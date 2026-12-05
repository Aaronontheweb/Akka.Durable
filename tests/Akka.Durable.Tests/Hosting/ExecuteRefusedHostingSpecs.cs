using Akka.Durable.Tests.Fixtures;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public abstract class WorkRefusedHostingSpec(ITestOutputHelper output) : CounterHostingSpec(output)
{
    protected override EntityDefinition<CounterState, CounterCommand, CounterEvent> Definition =>
        Counter.Definition with
        {
            Decide = (state, command, context) => command is Increment request
                ? context.Persist(new Incremented(request.By))
                    .Then(Railway.Calculate(new Adjust(request.By))).Reply(request, new Accepted())
                : Counter.Decide(state, command, context),
        };

    [Fact]
    public async Task Work_with_another_entitys_continuation_is_refused_before_the_event_and_reply()
    {
        var entity = DurableCounterRef("owner");
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => entity.Ask(new Increment(3), AskCancellation()));
        Assert.Contains("own state, command and event types", error.Message);
        Assert.Equal(new StateSnapshot<CounterState>(new CounterState(0, false), 0), await entity.GetStateAsync(AskCancellation()));
        Assert.Empty(await entity.GetPendingWorkAsync(AskCancellation()));
    }
}

public sealed class LocalWorkRefusedHostingSpecs(ITestOutputHelper output) : WorkRefusedHostingSpec(output)
{
    protected override ShardedHosting? Sharding => null;
}

public sealed class ShardedWorkRefusedHostingSpecs(ITestOutputHelper output) : WorkRefusedHostingSpec(output)
{
    protected override ShardedHosting? Sharding => new();
    protected override void ConfigureCluster(Akka.Hosting.AkkaConfigurationBuilder builder) =>
        ConfigureSingleNodeCluster(builder);
}
