using Akka.Actor;
using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Akka.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class StepWorkflowJournalMarkerSpecs(ITestOutputHelper output) : CheckoutWorkflowKit(output)
{
    private readonly ProbeWorld _world = new();

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services)
    {
        base.ConfigureTestServices(context, services);
        _world.ProbePolicy = Retry.Every(TimeSpan.FromMilliseconds(200), attempts: 4);
        services.AddProbe(_world);
    }

    protected override void ConfigureMore(AkkaConfigurationBuilder builder) => builder
        .WithCustomSerializer(CounterSerializer.CreateSerializerDetails)
        .WithCustomSerializer(ProbeSerializer.CreateSerializerDetails)
        .WithDurableEntity(ProbeEntity.Definition(_world, EntityOptions.Default with { WorkTimeout = TimeSpan.FromSeconds(30) }));

    private IDurableEntityRef<CounterCommand, CounterState, CounterEvent> Counter(string id) =>
        DurableEntityRef<CounterCommand, CounterState, CounterEvent>(id);

    [Fact]
    public async Task Everything_the_library_writes_to_a_journal_carries_the_marker_and_the_authors_events_do_not()
    {
        _world.OnProbe = (_, _) => Task.FromResult<CounterCommand>(new NoHandler("answer:a"));
        var workflow = CheckoutRef("k1");
        await workflow.Start(new Akka.Durable.Tests.Fixtures.Checkouts.PlaceOrder("k1", 100), AskCancellation());
        await workflow.WaitForOutcome(AskCancellation());

        // The entity writes an event of its own, the record of the effect, and the record of its answer.
        EntityRef<CounterCommand>("k2").Tell(new NoHandler("issue:a"));
        await AwaitAssertAsync(async () => Assert.Equal(101, (await Counter("k2").GetStateAsync(AskCancellation())).State.Count),
            TimeSpan.FromSeconds(15), cancellationToken: TestCancellation);

        var workflowJournal = await StoredBy("step-workflow|checkouts|k1");
        Assert.NotEmpty(workflowJournal);
        Assert.All(workflowJournal, record => Assert.IsAssignableFrom<IDurableJournalRecord>(record));

        var entityJournal = await StoredBy(EntityOptions.DefaultPersistenceIdFactory(new EntityId("k2"), Fixtures.Counter.TypeName));
        var own = entityJournal.OfType<CounterEvent>().ToArray();
        var library = entityJournal.Where(record => record is not CounterEvent).ToArray();
        Assert.NotEmpty(own);
        Assert.NotEmpty(library);
        Assert.All(own, e => Assert.False(((object)e) is IDurableJournalRecord, $"{e} carries the marker."));
        Assert.All(library, record => Assert.IsAssignableFrom<IDurableJournalRecord>(record));
    }

    private async Task<object[]> StoredBy(string persistenceId)
    {
        var probe = CreateTestProbe();
        Sys.ActorOf(Props.Create(() => new JournalReader(persistenceId, probe.Ref)));
        return (await probe.ExpectMsgAsync<JournalEntries>(cancellationToken: TestCancellation)).Items;
    }
}
