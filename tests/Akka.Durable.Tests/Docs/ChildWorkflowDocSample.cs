using Akka.Actor;
using Akka.Hosting;
using Akka.Serialization;
using Akka.Serialization.V2;

namespace Akka.Durable.Tests.Docs.ChildWorkflows;

public interface IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-stock-input-v1")]
public sealed record CheckStock([property: AkkaField(0)] int Units) : IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-awaiting-count-v1", AllowEmpty = true)]
public sealed record AwaitingCount : IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-stock-counted-v1")]
public sealed record StockCounted([property: AkkaField(0)] int Units) : IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-stop-stock-check-v1", AllowEmpty = true)]
public sealed record StopStockCheck : IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-stock-fact-v1")]
public readonly union StockFact(StockCounted, StopStockCheck) : IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-stock-available-v1", AllowEmpty = true)]
public sealed record StockAvailable : IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-stock-short-v1")]
public sealed record StockShort([property: AkkaField(0)] int MissingUnits) : IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-stock-check-cancelled-v1", AllowEmpty = true)]
public sealed record StockCheckCancelled : IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-stock-outcome-v1")]
public readonly union StockOutcome(StockAvailable, StockShort, StockCheckCancelled) : IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-release-input-v1")]
public sealed record ReleaseShipment([property: AkkaField(0)] string Shipment, [property: AkkaField(1)] int Units)
    : IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-opening-stock-check-v1", AllowEmpty = true)]
public sealed record OpeningStockCheck : IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-reading-stock-check-v1", AllowEmpty = true)]
public sealed record ReadingStockCheck : IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-release-state-v1")]
public readonly union ReleaseState(OpeningStockCheck, ReadingStockCheck) : IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-stock-check-opened-v1", AllowEmpty = true)]
public sealed record StockCheckOpened : IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-stock-check-pending-v1", AllowEmpty = true)]
public sealed record StockCheckPending : IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-stock-checked-v1")]
public sealed record StockChecked([property: AkkaField(0)] StockOutcome Outcome) : IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-stock-check-unavailable-v1")]
public sealed record StockCheckUnavailable([property: AkkaField(0)] GaveUpReason Reason) : IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-release-cancelled-v1", AllowEmpty = true)]
public sealed record ReleaseCancelled : IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-release-fact-v1")]
public readonly union ReleaseFact(StockCheckOpened, StockCheckPending, StockChecked, StockCheckUnavailable, ReleaseCancelled)
    : IShipmentProtocol;

[AkkaSerializable(Manifest = "shipment-decision-v1")]
public sealed record ShipmentDecision([property: AkkaField(0)] bool MayShip) : IShipmentProtocol;

[AkkaSerializer<IShipmentProtocol>("child-workflow-doc-sample", 22622)]
public sealed partial class StockCheckSampleSerializer : AkkaSerializer
{
    public static partial SerializerDetails CreateSerializerDetails(ExtendedActorSystem system);
}

public static class ChildWorkflowDocSample
{
    // <sample child>
    public static readonly WorkflowDefinition<CheckStock, AwaitingCount, StockFact, StockOutcome> StockCheck = new(
        new WorkflowTypeName("stock-checks"),
        Start: _ => new AwaitingCount(),
        Work: (_, ctx) => ctx.Nothing(),
        Decide: (_, fact, ctx) => fact switch
        {
            StockCounted count when count.Units >= ctx.Input.Units => ctx.Finish(new StockAvailable()),
            StockCounted count => ctx.Finish(new StockShort(ctx.Input.Units - count.Units)),
            StopStockCheck => ctx.Finish(new StockCheckCancelled()),
        },
        Cancel: _ => new StopStockCheck(),
        GaveUp: _ => new StopStockCheck());
    // </sample child>

    // <sample parent>
    public static readonly WorkflowDefinition<ReleaseShipment, ReleaseState, ReleaseFact, ShipmentDecision> Release = new(
        new WorkflowTypeName("shipment-releases"),
        Start: _ => new OpeningStockCheck(),
        Work: (state, ctx) => state switch
        {
            OpeningStockCheck => ctx.StartChild(StockCheck, CheckOf(ctx.Input), new CheckStock(ctx.Input.Units),
                reply => reply switch
                {
                    Started or AlreadyRunning => new StockCheckOpened(),
                    AlreadyFinished<StockOutcome> done => new StockChecked(done.Outcome),
                }),
            ReadingStockCheck => ctx.ObserveChild(StockCheck, CheckOf(ctx.Input), status => status switch
            {
                WorkflowFinished<StockOutcome> done => new StockChecked(done.Outcome),
                WorkflowRunning<AwaitingCount> or WorkflowNotStarted => new StockCheckPending(),
            }),
        },
        Decide: (_, fact, ctx) => fact switch
        {
            StockCheckOpened => ctx.Next(new ReadingStockCheck()),
            StockCheckPending or StockCheckUnavailable => ctx.Again(TimeSpan.FromSeconds(3)),
            StockChecked check => ctx.Finish(new ShipmentDecision(check.Outcome is StockAvailable)),
            ReleaseCancelled => ctx.Finish(new ShipmentDecision(false)),
        },
        Cancel: _ => new ReleaseCancelled(),
        GaveUp: g => new StockCheckUnavailable(g.Reason));

    public static WorkflowId CheckOf(ReleaseShipment shipment) => new($"stock-{shipment.Shipment}");
    // </sample parent>

    public static void Host(AkkaConfigurationBuilder akka)
    {
        // <sample host>
        akka.WithCustomSerializer(StockCheckSampleSerializer.CreateSerializerDetails)
            .WithDurableWorkflow(StockCheck)
            .WithDurableWorkflow(Release);
        // </sample host>
    }
}
