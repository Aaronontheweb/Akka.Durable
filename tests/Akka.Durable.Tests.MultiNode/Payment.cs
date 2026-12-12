using Akka.Serialization.V2;

namespace Akka.Durable.Tests.MultiNode;

// One run: charge a card (a service call), wait, then book the receipt in the ledger entity.
public interface IPaymentPayload;

[AkkaSerializer<IPaymentPayload>("durable-multinode-test", 22951)]
public sealed partial class PaymentSerializer : AkkaSerializer;

[AkkaSerializable(Manifest = "mn-charge-v1")]
public sealed record Charge([property: AkkaField(0)] string Run, [property: AkkaField(1)] int WaitSeconds) : IPaymentPayload;

[AkkaSerializable(Manifest = "mn-charged-v1")]
public sealed record Charged([property: AkkaField(0)] string Receipt) : IPaymentPayload;

[AkkaSerializable(Manifest = "mn-waiting-v1")]
public sealed record Waiting([property: AkkaField(0)] string Run, [property: AkkaField(1)] string Receipt,
    [property: AkkaField(2)] int Seconds) : IPaymentPayload;

[AkkaSerializable(Manifest = "mn-booking-v1")]
public sealed record Booking([property: AkkaField(0)] string Run, [property: AkkaField(1)] string Receipt) : IPaymentPayload;

[AkkaSerializable(Manifest = "mn-paid-v1")]
public sealed record Paid([property: AkkaField(0)] string Receipt) : IPaymentPayload;

[AkkaSerializable(Manifest = "mn-book-v1")]
public sealed record Book([property: AkkaField(0)] string Receipt) : IReplies<Book, Booked>, IPaymentPayload;

[AkkaSerializable(Manifest = "mn-booked-v1")]
public sealed record Booked([property: AkkaField(0)] string Receipt) : IPaymentPayload;

[AkkaSerializable(Manifest = "mn-receipt-added-v1")]
public sealed record ReceiptAdded([property: AkkaField(0)] string Receipt) : IPaymentPayload;

[AkkaSerializable(Manifest = "mn-ledger-v1")]
public sealed record Ledger([property: AkkaField(0)] int Receipts) : IPaymentPayload;

public readonly union PaymentStep(Charge, Waiting, Booking);
public readonly union PaymentAnswer(Charged, Booked);

public static class LedgerEntity
{
    public static readonly EntityDefinition<Ledger, Book, ReceiptAdded> Definition = new(
        new EntityTypeName("mn-ledger"), _ => new(0),
        (_, book, ctx) => ctx.Persist(new ReceiptAdded(book.Receipt)).Reply(book, new Booked(book.Receipt)),
        (state, _) => new(state.Receipts + 1));
}

public static class PaymentWorkflow
{
    public static readonly StepWorkflow<PaymentStep, NoMessage, PaymentAnswer, Paid> Definition =
        new(new WorkflowName("mn-payment"), steps => steps
                .Step<Charge>(enter: Work.Issue, on: rules => rules
                    .Answer<Charged>((step, charged, ctx) => ctx.Go(new Waiting(step.Run, charged.Receipt, step.WaitSeconds))))
                .Step<Waiting>(wait: step => TimeSpan.FromSeconds(step.Seconds), on: rules => rules
                    .Wake((step, ctx) => ctx.Go(new Booking(step.Run, step.Receipt))))
                .Step<Booking>(enter: Work.Issue, on: rules => rules
                    .Answer<Booked>((_, booked, ctx) => ctx.Finish(new Paid(booked.Receipt)))),
            effects => effects
                .Effect((CardService cards, Charge step) => cards.Charge(Durable.Delivery.Id, Durable.Token),
                    answer: (_, receipt) => new Charged(receipt),
                    retry: Retry.UntilAcknowledged(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(5)))
                .Effect((EffectContext context, Booking step) =>
                        context.Ask(LedgerEntity.Definition.At(new EntityId(step.Run)), new Book(step.Receipt)),
                    answer: (_, reply) => reply));
}

/// <summary>
/// The outside service. Each call writes its node and delivery ID to a file that every node can read,
/// then waits until the test opens the gate. So the test knows which node runs the step, and the step is still running
/// when the test stops that node.
/// </summary>
public sealed class CardService(string node, DirectoryInfo shared)
{
    private string Calls => Path.Combine(shared.FullName, "calls");
    private string Gate => Path.Combine(shared.FullName, "gate");

    public async Task<string> Charge(string delivery, CancellationToken ct)
    {
        await File.AppendAllTextAsync(Calls, $"{node} {delivery}\n", ct);
        while (!File.Exists(Gate)) await Task.Delay(50, ct);
        return $"receipt-{delivery}";
    }

    public void OpenGate() => File.WriteAllText(Gate, "");

    public IReadOnlyList<(string Node, string Delivery)> ReadCalls() => !File.Exists(Calls) ? [] :
        [.. File.ReadAllLines(Calls).Select(line => line.Split(' ')).Select(parts => (parts[0], parts[1]))];
}
