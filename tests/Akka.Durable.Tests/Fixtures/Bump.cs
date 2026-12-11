// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using Akka.Actor;
using Akka.Serialization;
using Akka.Serialization.V2;

namespace Akka.Durable.Tests.Fixtures.Bumps;

public enum Plan { Send, Stay, Twice, Unhosted }

public interface IBumpProtocol;

[AkkaSerializable(Manifest = "bump-input-v1")]
public sealed record BumpInput([property: AkkaField(0)] int By, [property: AkkaField(1)] Plan Plan) : IBumpProtocol;
[AkkaSerializable(Manifest = "bump-adjusted-v1")]
public sealed record BumpAdjusted([property: AkkaField(0)] int Count) : IBumpProtocol;
[AkkaSerializable(Manifest = "bump-rejected-v1")]
public sealed record BumpRejected([property: AkkaField(0)] string Reason) : IBumpProtocol;
[AkkaSerializable(Manifest = "bump-noted-v1")]
public sealed record BumpNoted([property: AkkaField(0)] string Note) : IBumpProtocol;
[AkkaSerializable(Manifest = "bump-fact-v1")]
public readonly union BumpFact(BumpAdjusted, BumpRejected, BumpNoted) : IBumpProtocol;
// The outcome is the fact that ended the workflow. A Notify or a cancel arrives as BumpNoted.
[AkkaSerializable(Manifest = "bump-ended-v1")]
public sealed record Ended([property: AkkaField(0)] BumpFact Last) : IBumpProtocol;

[AkkaSerializer<IBumpProtocol>("bump-test", 22605)]
public sealed partial class BumpSerializer : AkkaSerializer
{
    public static partial SerializerDetails CreateSerializerDetails(ExtendedActorSystem system);
}

public sealed class Bump : Workflow<BumpInput, BumpFact, Ended>
{
    public static readonly WorkflowType<BumpInput, BumpFact, Ended> Definition = Define<Bump>("bumps");

    protected override async Durable<Ended> Run(BumpInput input, WorkflowContext<BumpFact> ctx)
    {
        var id = new EntityId(ctx.Id.Value);
        if (input.Plan == Plan.Unhosted)
        {
            await ctx.Entity(Counter.Definition.At(id)).Ask(new Increment(input.By));
            return new Ended(new BumpNoted("incremented"));
        }
        var railway = ctx.Entity(Railway.Definition.At(id));
        var reply = await railway.Ask(new Adjust(input.By));
        if (input.Plan == Plan.Twice) reply = await railway.Ask(new Adjust(input.By));
        if (input.Plan == Plan.Stay)
        {
            while (true)
            {
                var signal = await ctx.Wait();
                if (signal is BumpNoted note && note.Note.StartsWith("end:", StringComparison.Ordinal)) break;
            }
        }
        return reply switch
        {
            Adjusted adjusted => new Ended(new BumpAdjusted(adjusted.Count)),
            AdjustmentRejected refused => new Ended(new BumpRejected(refused.Reason)),
        };
    }
}
