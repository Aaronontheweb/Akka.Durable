using Akka.Actor;
using Akka.Durable.TestKit;
using Akka.Durable.Tests.Docs.ChildWorkflows;
using Akka.Hosting;
using Akka.Persistence;
using Akka.Persistence.TestKit;
using Xunit;
using static Akka.Durable.Tests.Docs.ChildWorkflows.ChildWorkflowDocSample;

namespace Akka.Durable.Tests.Hosting;

public sealed class AwaitChildSpecs(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    private static readonly WorkflowId ParentId = new("release");

    private static readonly AwaitWorkflow<ReleaseShipment, OpeningStockCheck, StockFact, ShipmentDecision> Parent = new(
        new WorkflowTypeName("awaited-child-release"), _ => new OpeningStockCheck(), ReleaseWithChild,
        _ => new StopStockCheck(), (_, _, _) => new StayTransition());

    protected override bool VerifyMessageSerialization => true;

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider) => builder
        .WithCustomSerializer(StockCheckSampleSerializer.CreateSerializerDetails)
        .WithDurableWorkflow(StockCheck)
        .WithDurableWorkflow(Parent);

    private IWorkflowRef<ReleaseShipment, AwaitWorkflowState, AwaitWorkflowFact, ShipmentDecision> ParentRef =>
        WorkflowRef<ReleaseShipment, AwaitWorkflowState, AwaitWorkflowFact, ShipmentDecision>(ParentId.Value);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_restarted_parent_reuses_its_recorded_start_and_observation(bool childAlreadyFinished)
    {
        var shipment = new ReleaseShipment("shipment", Units: 5);
        var child = StockRef(shipment);
        if (childAlreadyFinished)
        {
            await child.Start(new CheckStock(5), AskCancellation());
            await FinishChild(child);
        }

        var parent = ParentRef;
        await parent.Start(shipment, AskCancellation());
        var before = await parent.WaitForStateAsync(
            status => status.Value is WorkflowRunning<AwaitWorkflowState> { State.CompletedCount: 2 }, AskCancellation());
        var state = Assert.IsType<WorkflowRunning<AwaitWorkflowState>>(before.State.Value).State;
        var observed = Assert.IsType<AwaitChildReply>(state.Completed[1].Value);
        var childState = (await child.GetStateAsync(AskCancellation())).State;
        Assert.Equal(childState.Value switch
        {
            WorkflowRunning<AwaitingCount> running => running.Since,
            WorkflowFinished<StockOutcome> finished => finished.At,
            _ => throw new InvalidOperationException("Expected a child that started."),
        }, observed.At);

        // A running observation becomes stale while the parent is down. Recovery must still use the
        // original running state rather than read the child's new finished state.
        var actor = await ActorOf(Parent.Definition.TypeName, parent.Id);
        Watch(actor);
        actor.Tell(PoisonPill.Instance);
        await ExpectTerminatedAsync(actor, cancellationToken: TestCancellation);
        if (!childAlreadyFinished) await FinishChild(child);

        await ActivateParent();
        await parent.Notify(Parent.Signal(new StockCounted(7)), AskCancellation());
        Assert.Equal(new ShipmentDecision(true), await parent.WaitForOutcome(AskCancellation()));
    }

    [Fact]
    public async Task An_unrecorded_start_reply_is_interrupted_and_can_retry_the_original_child_id()
    {
        var shipment = new ReleaseShipment("shipment", Units: 5);
        var parent = ParentRef;
        var child = StockRef(shipment);
        await parent.GetStateAsync(AskCancellation());
        var actor = await ActorOf(Parent.Definition.TypeName, parent.Id);
        Watch(actor);
        await WithJournalWrite(write => write.SetInterceptorAsync(new LoseStartReply()), async () =>
        {
            await parent.Start(shipment, AskCancellation());
            await ExpectTerminatedAsync(actor, cancellationToken: TestCancellation);
        });

        await FinishChild(child);
        await ActivateParent();
        Assert.Equal(new ShipmentDecision(true), await parent.WaitForOutcome(AskCancellation()));
    }

    private static async Task<Transition<OpeningStockCheck, ShipmentDecision>> ReleaseWithChild(OpeningStockCheck state,
        WorkflowAwaitContext<ReleaseShipment, OpeningStockCheck, StockFact, ShipmentDecision> flow)
    {
        var childId = CheckOf(flow.Input);
        var input = new CheckStock(flow.Input.Units);
        var start = await flow.StartChild(StockCheck, childId, input);
        if (start.Value is WorkflowUnanswered { Reason: GaveUpReason.Interrupted })
        {
            var retry = await flow.StartChild(StockCheck, childId, input);
            return flow.Finish(new(retry.Value is WorkflowReplied<StartResult<StockOutcome>>
                { Reply.Value: AlreadyFinished<StockOutcome> { Outcome.Value: StockAvailable } }));
        }

        var observation = await flow.ObserveChild(StockCheck, childId);
        _ = await flow.Receive();
        var mayShip = (start.Value, observation.Value) switch
        {
            (WorkflowReplied<StartResult<StockOutcome>> { Reply.Value: Started },
                WorkflowReplied<WorkflowStatus<AwaitingCount, StockOutcome>> { Reply.Value: WorkflowRunning<AwaitingCount> }) => true,
            (WorkflowReplied<StartResult<StockOutcome>> { Reply.Value: AlreadyFinished<StockOutcome> { Outcome.Value: StockAvailable } },
                WorkflowReplied<WorkflowStatus<AwaitingCount, StockOutcome>> { Reply.Value: WorkflowFinished<StockOutcome> { Outcome.Value: StockAvailable } }) => true,
            _ => false,
        };
        return flow.Finish(new(mayShip));
    }

    private IWorkflowRef<CheckStock, AwaitingCount, StockFact, StockOutcome> StockRef(ReleaseShipment shipment) =>
        WorkflowRef<CheckStock, AwaitingCount, StockFact, StockOutcome>(CheckOf(shipment).Value);

    private async Task FinishChild(IWorkflowRef<CheckStock, AwaitingCount, StockFact, StockOutcome> child)
    {
        await child.Notify(new StockCounted(7), AskCancellation());
        Assert.IsType<StockAvailable>((await child.WaitForOutcome(AskCancellation())).Value);
    }

    private Task ActivateParent() => AwaitAssertAsync(
        () => ParentRef.GetStateAsync(AskCancellation(TimeSpan.FromMilliseconds(500))), cancellationToken: TestCancellation);

    private Task<IActorRef> ActorOf(WorkflowTypeName type, WorkflowId id) =>
        Sys.ActorSelection($"/user/{LocalEntityHost.ActorName(new EntityTypeName(type.Value))}/{id.Value}")
            .ResolveOne(TimeSpan.FromSeconds(5), TestCancellation);

    private sealed class LoseStartReply : IJournalInterceptor
    {
        public Task InterceptAsync(IPersistentRepresentation message) => message.Payload is WfEvent
            {
                Value: WfFactRecorded { Fact: AwaitWorkflowFact { Value: AwaitChildReply { Kind: AwaitChildReplyKind.Started } } }
            }
            ? Task.FromException(new InvalidOperationException("Could not store the start reply."))
            : Task.CompletedTask;
    }
}
