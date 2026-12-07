using Akka.Actor;
using Akka.Serialization;
using Akka.Serialization.V2;

namespace Akka.Durable.Tests.Steps;

[AkkaSerializer<IStepSampleProtocol>("step-test", 22636)]
[AkkaSerializerIncludes<BillingData>]
[AkkaSerializerIncludes<BillingReport>]
[AkkaSerializerIncludes<ChargeData>]
[AkkaSerializerIncludes<ChargeSucceeded>]
[AkkaSerializerIncludes<ChargeDeclined>]
[AkkaSerializerIncludes<CancelCharge>]
[AkkaSerializerIncludes<PayNow>]
public sealed partial class StepSampleSerializer : AkkaSerializer
{
    public static partial SerializerDetails CreateSerializerDetails(ExtendedActorSystem system);
}

public interface IStepSampleProtocol;
