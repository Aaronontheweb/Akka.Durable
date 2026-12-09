using System.Threading.Channels;
using Akka.Actor;
using Akka.Cluster.Sharding;
using Akka.Durable.Tests.Fixtures;
using Akka.Reminders.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class RetryWakeFailureSpecs(ITestOutputHelper output) : CounterHostingSpec(output)
{
    private readonly SwitchableReminderStorage _store = new();
    private readonly ControlledCompute _service = new();
    private static readonly TimeSpan Delay = TimeSpan.FromMilliseconds(100);

    protected override ShardedHosting? Sharding => null;

    protected override IReminderStorage CreateReminderStorage(ActorSystem system) => _store;

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services) =>
        services.AddCounterServices().AddSingleton<IComputeService>(_service);

    protected override EntityDefinition<CounterState, CounterCommand, CounterEvent> Definition => (Counter.Definition with
    {
        Options = EntityOptions.Default with { WorkTimeout = TimeSpan.FromSeconds(2) },
        Decide = (state, command, ctx) => command is IncrementViaService request
            ? ctx.Persist(new ServiceIncrementStarted(request))
                .Then(Counter.Compute(request)).Reply(request, new Accepted())
            : Counter.Decide(state, command, ctx),
    }).WithComputeRetry(Retry.Every(Delay, 3));

    [Fact]
    public async Task The_original_backstop_recovers_work_after_a_retry_wake_write_is_refused()
    {
        const string id = "retry-wake-refused";
        var origin = CreateTestProbe();
        var region = ActorRegistry.Get<EntityRegion<CounterCommand>>();
        region.Tell(new ShardingEnvelope(id, (CounterCommand)new IncrementViaService(3, false)), origin.Ref);
        await origin.ExpectMsgAsync<Accepted>(cancellationToken: TestCancellation);
        var first = await _service.Deliveries.Reader.ReadAsync(TestCancellation);
        Assert.Equal(1, first.Attempt);
        Assert.Equal(1, _store.Writes(id));

        _store.Failing = true;
        _service.First.SetException(new InvalidOperationException("Provider did not answer."));
        var nack = await origin.ExpectMsgAsync<Status.Failure>(cancellationToken: TestCancellation);
        Assert.Contains("unavailable", nack.Cause.ToString(), StringComparison.OrdinalIgnoreCase);
        Assert.Equal(1, _store.FailedWrites);
        Assert.Equal(1, _store.Writes(id));
        _store.Failing = false;

        // Only the original reminder can reach the entity. A command or query here could activate it.
        var second = await _service.Deliveries.Reader.ReadAsync(TestCancellation).AsTask()
            .WaitAsync(TimeSpan.FromSeconds(8), TestCancellation);
        Assert.Equal(first.Id, second.Id);
        Assert.Equal(2, second.Attempt);
        Assert.True(_store.Deliveries(id) >= 1);
        await DurableCounterRef(id).WaitForStateAsync(state => state.Count == 6, AskCancellation());
        Assert.Empty(await PendingWork<CounterCommand>(id));
    }

    private sealed class ControlledCompute : IComputeService
    {
        public Channel<WorkDelivery> Deliveries { get; } = Channel.CreateUnbounded<WorkDelivery>();
        public TaskCompletionSource<int> First { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task<int> Compute(IncrementViaService request, WorkDelivery delivery, CancellationToken cancellationToken)
        {
            await Deliveries.Writer.WriteAsync(delivery, cancellationToken);
            return delivery.Attempt == 1 ? await First.Task.WaitAsync(cancellationToken) : request.By * 2;
        }
    }
}
