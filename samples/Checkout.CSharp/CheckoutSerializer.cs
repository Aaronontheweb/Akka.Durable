using Akka.Serialization.V2;

namespace Checkout;

// Every serialized type implements ICheckoutPayload, so one generated serializer covers them all.
public interface ICheckoutPayload;

[AkkaSerializer<ICheckoutPayload>("checkout", 7401)]
public sealed partial class CheckoutSerializer : AkkaSerializer;
