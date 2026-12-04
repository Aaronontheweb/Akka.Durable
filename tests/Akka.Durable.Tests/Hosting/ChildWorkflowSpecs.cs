using Akka.Actor;
using Akka.Durable.TestKit;
using Akka.Durable.Tests.Docs.ChildWorkflows;
using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Akka.Persistence;
using Akka.Persistence.TestKit;
using Microsoft.Extensions.DependencyInjection;
using Xunit;
using static Akka.Durable.Tests.Docs.ChildWorkflows.ChildWorkflowDocSample;

namespace Akka.Durable.Tests.Hosting;

public sealed class ChildWorkflowSpecs(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider) =>
        ChildWorkflowDocSample.Host(builder);

    [Fact]
    public async Task A_lost_start_reply_is_retried_against_the_same_finished_child()
    {
        var shipment = new ReleaseShipment("order-1", Units: 5);
        var parent = ReleaseRef(shipment);
        var child = StockRef(shipment);
        var failedWrite = new LoseStartReply();

        await WithJournalWrite(write => write.SetInterceptorAsync(failedWrite), async () =>
        {
            await parent.Start(shipment, AskCancellation());
            await failedWrite.Entered.Task.WaitAsync(AskCancellation());
            var actor = await ActorOf(Release.TypeName, parent.Id);
            Watch(actor);
            failedWrite.Release.TrySetResult();
            await ExpectTerminatedAsync(actor, cancellationToken: TestCancellation);
        });

        await child.Notify(new StockCounted(7), AskCancellation());
        Assert.IsType<StockAvailable>((await child.WaitForOutcome(AskCancellation())).Value);
        await Stop(StockCheck.TypeName, child.Id);

        // The recovered parent sees Interrupted, repeats its start, and receives the original child's outcome.
        Assert.Equal(new ShipmentDecision(true), await parent.WaitForOutcome(AskCancellation()));
        var facts = await JournalOf(Release.TypeName, parent.Id);
        Assert.Contains(facts, record => record is WfFactRecorded
        {
            Fact: ReleaseFact { Value: StockCheckUnavailable { Reason: GaveUpReason.Interrupted } },
        });
        Assert.DoesNotContain(facts, record => record is WfFactRecorded { Fact: ReleaseFact { Value: StockCheckOpened } });
        Assert.Single((await JournalOf(StockCheck.TypeName, child.Id)).OfType<WfStarted>());
    }

    [Fact]
    public async Task A_parent_recovers_during_the_wait_and_reads_a_child_that_finished_while_it_was_stopped()
    {
        var shipment = new ReleaseShipment("order-2", Units: 5);
        var parent = ReleaseRef(shipment);
        var child = StockRef(shipment);
        await parent.Start(shipment, AskCancellation());

        // A pending child read has settled. The parent is waiting on its durable Again(delay).
        var region = Host.Services.GetRequiredService<
            IRequiredActor<WorkflowRegion<ReleaseShipment, ReleaseState, ReleaseFact, ShipmentDecision>>>().ActorRef;
        var hosted = new EntityRef<WfCommand, WfState, WfEvent>(new EntityId(parent.Id.Value), region, Sys, HeaderPropagation.None);
        await AwaitAssertAsync(async () =>
        {
            var running = Assert.IsType<WfRunning>((await hosted.GetStateAsync(AskCancellation())).State.Value);
            Assert.IsType<ReadingStockCheck>(((ReleaseState)running.State).Value);
            Assert.NotNull(running.Delayed);
        }, cancellationToken: TestCancellation);
        await Stop(Release.TypeName, parent.Id);

        // A repeat with a different input still sees the existing run and cannot change the original request.
        Assert.IsType<AlreadyRunning>((await child.Start(new CheckStock(2), AskCancellation())).Value);
        await child.Notify(new StockCounted(3), AskCancellation());
        Assert.Equal(new StockShort(2), (await child.WaitForOutcome(AskCancellation())).Value);
        await Stop(StockCheck.TypeName, child.Id);

        Assert.Equal(new ShipmentDecision(false), await parent.WaitForOutcome(AskCancellation()));
        var facts = await JournalOf(Release.TypeName, parent.Id);
        Assert.Contains(facts, record => record is WfFactRecorded { Fact: ReleaseFact { Value: StockCheckPending } });
        Assert.Contains(facts, record => record is WfFactRecorded
        {
            Fact: ReleaseFact { Value: StockChecked { Outcome.Value: StockShort { MissingUnits: 2 } } },
        });
        Assert.Single((await JournalOf(StockCheck.TypeName, child.Id)).OfType<WfStarted>());
    }

    private IWorkflowRef<ReleaseShipment, ReleaseState, ReleaseFact, ShipmentDecision> ReleaseRef(ReleaseShipment shipment) =>
        WorkflowRef<ReleaseShipment, ReleaseState, ReleaseFact, ShipmentDecision>(shipment.Shipment);

    private IWorkflowRef<CheckStock, AwaitingCount, StockFact, StockOutcome> StockRef(ReleaseShipment shipment) =>
        WorkflowRef<CheckStock, AwaitingCount, StockFact, StockOutcome>(CheckOf(shipment).Value);

    private Task<IActorRef> ActorOf(WorkflowTypeName type, WorkflowId id) =>
        Sys.ActorSelection($"/user/{LocalEntityHost.ActorName(new EntityTypeName(type.Value))}/{id.Value}")
            .ResolveOne(TimeSpan.FromSeconds(5), TestCancellation);

    private async Task Stop(WorkflowTypeName type, WorkflowId id)
    {
        var actor = await ActorOf(type, id);
        Watch(actor);
        actor.Tell(PoisonPill.Instance);
        await ExpectTerminatedAsync(actor, cancellationToken: TestCancellation);
    }

    private async Task<object[]> JournalOf(WorkflowTypeName type, WorkflowId id)
    {
        var probe = CreateTestProbe();
        var persistenceId = EntityOptions.DefaultPersistenceIdFactory(new EntityId(id.Value), new EntityTypeName(type.Value));
        Sys.ActorOf(Props.Create(() => new JournalReader(persistenceId, probe.Ref)));
        return (await probe.ExpectMsgAsync<object[]>(cancellationToken: TestCancellation))
            .Select(stored => ((WfEvent)stored).Value!).ToArray();
    }

    private sealed class LoseStartReply : IJournalInterceptor
    {
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task InterceptAsync(IPersistentRepresentation message)
        {
            if (message.Payload is not WfEvent { Value: WfFactRecorded { Fact: ReleaseFact { Value: StockCheckOpened } } })
                return;

            Entered.TrySetResult();
            await Release.Task.WaitAsync(TestCancellation);
            throw new InvalidOperationException("Could not store the start reply.");
        }
    }
}
