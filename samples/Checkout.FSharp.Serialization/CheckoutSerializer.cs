using Akka.Serialization.V2;

namespace Checkout;

// The serializer generator runs on C# only. This project reads the F# protocol and generates
// a serializer for every type that implements ICheckoutPayload.
[AkkaSerializer<ICheckoutPayload>("checkout", 7401)]
public sealed partial class CheckoutSerializer : AkkaSerializer;
