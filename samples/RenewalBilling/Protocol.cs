using Akka.Actor;
using Akka.Durable;
using Akka.Serialization;
using Akka.Serialization.V2;

namespace RenewalBilling;

public interface IWire;
public interface IInvoiceRequest : IReplies<InvoiceCommand, Ack> { Bill Bill { get; } }
[AkkaSerializable(Manifest = "renewal-issue-reply-v1")]
public sealed record IssueReply([property: AkkaField(0)] bool IssuanceAccepted) : IWire;
public enum VoidStatus { PendingProcessorOutcome, Voided, Refused }
[AkkaSerializable(Manifest = "renewal-void-reply-v1")]
public sealed record VoidReply([property: AkkaField(0)] VoidStatus Status) : IWire;

public enum InvoiceStatus { Missing, Issued, Collecting, VoidPending, Paid, Voided }
public enum IntentStatus { Missing, Confirming, Stopping, Captured, Closed }
public enum CollectionOutcome { Paid, Closed, NeedsAttention }

[AkkaSerializable(Manifest = "renewal-Bill-v1")]
public sealed record Bill([property: AkkaField(0)] string Invoice, [property: AkkaField(1)] string Attempt, [property: AkkaField(2)] int Cents, [property: AkkaField(3)] string PaidThrough) : IWire;

[AkkaSerializable(Manifest = "renewal-Ack-v1")]
public sealed record Ack([property: AkkaField(0)] bool Accepted) : IWire;

[AkkaSerializable(Manifest = "renewal-InvoiceState-v1")]
public sealed record InvoiceState([property: AkkaField(0)] Bill? Bill, [property: AkkaField(1)] InvoiceStatus Status) : IWire;

[AkkaSerializable(Manifest = "renewal-IntentState-v1")]
public sealed record IntentState([property: AkkaField(0)] Bill? Bill, [property: AkkaField(1)] IntentStatus Status) : IWire;

[AkkaSerializable(Manifest = "renewal-Issue-v1")]
public sealed record Issue([property: AkkaField(0)] Bill Bill) : IWire, IReplies<InvoiceCommand, IssueReply>
{
    public InvoiceCommand ToCommand() => new(this);
}

[AkkaSerializable(Manifest = "renewal-RequestVoid-v1")]
public sealed record RequestVoid([property: AkkaField(0)] Bill Bill) : IWire, IReplies<InvoiceCommand, VoidReply>
{
    public InvoiceCommand ToCommand() => new(this);
}

[AkkaSerializable(Manifest = "renewal-RecordPayment-v1")]
public sealed record RecordPayment([property: AkkaField(0)] Bill Bill) : IWire, IInvoiceRequest
{
    public InvoiceCommand ToCommand() => new(this);
}

[AkkaSerializable(Manifest = "renewal-ConfirmNoCharge-v1")]
public sealed record ConfirmNoCharge([property: AkkaField(0)] Bill Bill) : IWire, IInvoiceRequest
{
    public InvoiceCommand ToCommand() => new(this);
}

[AkkaSerializable(Manifest = "renewal-RowWritten-v1")]
public sealed record RowWritten([property: AkkaField(0)] Bill Bill) : IWire;

[AkkaSerializable(Manifest = "renewal-InvoiceIssued-v1")]
public sealed record InvoiceIssued([property: AkkaField(0)] Bill Bill) : IWire;

[AkkaSerializable(Manifest = "renewal-CollectionRequested-v1", AllowEmpty = true)]
public sealed record CollectionRequested() : IWire;

[AkkaSerializable(Manifest = "renewal-VoidHeld-v1", AllowEmpty = true)]
public sealed record VoidHeld() : IWire;

[AkkaSerializable(Manifest = "renewal-InvoiceVoided-v1", AllowEmpty = true)]
public sealed record InvoiceVoided() : IWire;

[AkkaSerializable(Manifest = "renewal-PaymentRecorded-v1", AllowEmpty = true)]
public sealed record PaymentRecorded() : IWire;

[AkkaSerializable(Manifest = "renewal-BeginCharge-v1")]
public sealed record BeginCharge([property: AkkaField(0)] Bill Bill) : IWire, IReplies<IntentCommand, Ack>
{
    public IntentCommand ToCommand() => new(this);
}

[AkkaSerializable(Manifest = "renewal-StopCharge-v1")]
public sealed record StopCharge([property: AkkaField(0)] Bill Bill) : IWire, IReplies<IntentCommand, Ack>
{
    public IntentCommand ToCommand() => new(this);
}

[AkkaSerializable(Manifest = "renewal-ProcessorResult-v1")]
public sealed record ProcessorResult([property: AkkaField(0)] Bill Bill, [property: AkkaField(1)] bool Captured) : IWire;

[AkkaSerializable(Manifest = "renewal-ChargeStarted-v1")]
public sealed record ChargeStarted([property: AkkaField(0)] Bill Bill) : IWire;

[AkkaSerializable(Manifest = "renewal-StopRequested-v1", AllowEmpty = true)]
public sealed record StopRequested() : IWire;

[AkkaSerializable(Manifest = "renewal-MoneyTaken-v1", AllowEmpty = true)]
public sealed record MoneyTaken() : IWire;

[AkkaSerializable(Manifest = "renewal-ChargeClosed-v1")]
public sealed record ChargeClosed([property: AkkaField(0)] Bill Bill) : IWire;

[AkkaSerializable(Manifest = "renewal-WriteInvoiceRow-v1")]
public sealed record WriteInvoiceRow([property: AkkaField(0)] Bill Bill) : IWire;

[AkkaSerializable(Manifest = "renewal-ConfirmCard-v1")]
public sealed record ConfirmCard([property: AkkaField(0)] Bill Bill) : IWire;

[AkkaSerializable(Manifest = "renewal-ReconcileCard-v1")]
public sealed record ReconcileCard([property: AkkaField(0)] Bill Bill) : IWire;

[AkkaSerializable(Manifest = "renewal-GrantPaidTerm-v1")]
public sealed record GrantPaidTerm([property: AkkaField(0)] Bill Bill) : IWire;

[AkkaSerializable(Manifest = "renewal-notify-collection-v1")]
public sealed record NotifyCollection([property: AkkaField(0)] string Invoice,
    [property: AkkaField(1)] CollectionSignal Signal) : IWire;

[AkkaSerializable(Manifest = "renewal-CollectionEnd-v1")]
public sealed record CollectionEnd([property: AkkaField(0)] CollectionOutcome Outcome) : IWire;

[AkkaSerializable(Manifest = "renewal-InvoiceCommand-v1")]
public readonly union InvoiceCommand(Issue, RequestVoid, RecordPayment, ConfirmNoCharge, RowWritten) : IWire;

[AkkaSerializable(Manifest = "renewal-InvoiceEvent-v1")]
public readonly union InvoiceEvent(InvoiceIssued, CollectionRequested, VoidHeld, InvoiceVoided, PaymentRecorded) : IWire;

[AkkaSerializable(Manifest = "renewal-IntentCommand-v1")]
public readonly union IntentCommand(BeginCharge, StopCharge, ProcessorResult) : IWire;

[AkkaSerializable(Manifest = "renewal-IntentEvent-v1")]
public readonly union IntentEvent(ChargeStarted, StopRequested, MoneyTaken, ChargeClosed) : IWire;

[AkkaSerializer<IWire>("renewal-wire", 29718)]
public sealed partial class WireSerializer : AkkaSerializer
{
    public static partial SerializerDetails CreateSerializerDetails(ExtendedActorSystem system);
}
