using Akka.Serialization.V2;
using static Akka.Durable.FSharp.Tests.Protocol.CalculatorProtocol;
using static Akka.Durable.FSharp.Tests.Protocol.PaymentProtocol;

namespace Akka.Durable.FSharp.Tests.Serialization;

[AkkaSerializer<ICalculatorPayload>("fsharp-calculator", 22565)]
public sealed partial class CalculatorSerializer : AkkaSerializer;

[AkkaSerializer<IPaymentPayload>("fsharp-payment", 22564)]
public sealed partial class PaymentSerializer : AkkaSerializer;
