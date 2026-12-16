using System.Collections.Immutable;
using Akka.Serialization.V2;

namespace Akka.Durable.Tests.MultiNode;

// One run: charge a card (a service call), wait, then book the receipt in the ledger entity.
public interface IPaymentPayload;

[AkkaSerializer<IPaymentPayload>("durable-multinode-test", 22951)]
public sealed partial class PaymentSerializer : AkkaSerializer;

[AkkaSerializable(Manifest = "mn-charge-v1")]
public sealed record Charge([property: AkkaField(0)] string Run, [property: AkkaField(1)] string Ledger) : IPaymentPayload;

[AkkaSerializable(Manifest = "mn-charged-v1")]
public sealed record Charged([property: AkkaField(0)] string Receipt) : IPaymentPayload;

[AkkaSerializable(Manifest = "mn-waiting-v1")]
public sealed record Waiting([property: AkkaField(0)] string Ledger, [property: AkkaField(1)] string Receipt) : IPaymentPayload;

[AkkaSerializable(Manifest = "mn-booking-v1")]
public sealed record Booking([property: AkkaField(0)] string Ledger, [property: AkkaField(1)] string Receipt) : IPaymentPayload;

[AkkaSerializable(Manifest = "mn-paid-v1")]
public sealed record Paid([property: AkkaField(0)] string Receipt) : IPaymentPayload;

[AkkaSerializable(Manifest = "mn-book-v1")]
public sealed record Book([property: AkkaField(0)] string Receipt) : IReplies<Book, Booked>, IPaymentPayload;

[AkkaSerializable(Manifest = "mn-booked-v1")]
public sealed record Booked([property: AkkaField(0)] string Receipt) : IPaymentPayload;

[AkkaSerializable(Manifest = "mn-receipt-added-v1")]
public sealed record ReceiptAdded([property: AkkaField(0)] string Receipt) : IPaymentPayload;

[AkkaSerializable(Manifest = "mn-ledger-v1")]
public sealed record Ledger([property: AkkaField(0)] ImmutableArray<string> Receipts) : IPaymentPayload;

public readonly union PaymentStep(Charge, Waiting, Booking);
public readonly union PaymentAnswer(Charged, Booked);

public static class LedgerEntity
{
    public static readonly EntityDefinition<Ledger, Book, ReceiptAdded> Definition = new(
        new EntityTypeName("mn-ledger"), _ => new([]),
        // A node can stop after it saves a receipt and before the run records the reply. The run then sends it again.
        (state, book, ctx) => state.Receipts.Contains(book.Receipt)
            ? ctx.Reply(book, new Booked(book.Receipt))
            : ctx.Persist(new ReceiptAdded(book.Receipt)).Reply(book, new Booked(book.Receipt)),
        (state, added) => new(state.Receipts.Add(added.Receipt)));
}

public static class PaymentWorkflow
{
    public static readonly StepWorkflow<PaymentStep, NoMessage, PaymentAnswer, Paid> Definition =
        new(new WorkflowName("mn-payment"), steps => steps
                .Step<Charge>(enter: Work.Issue, on: rules => rules
                    .Answer<Charged>((step, charged, ctx) => ctx.Go(new Waiting(step.Ledger, charged.Receipt))))
                .Step<Waiting>(wait: _ => TimeSpan.FromSeconds(1), on: rules => rules
                    .Wake((step, ctx) => ctx.Go(new Booking(step.Ledger, step.Receipt))))
                .Step<Booking>(enter: Work.Issue, on: rules => rules
                    .Answer<Booked>((_, booked, ctx) => ctx.Finish(new Paid(booked.Receipt)))),
            effects => effects
                .Effect((EffectContext context, CardService cards, Charge step) => cards.Charge(step.Run, context.Delivery.Id, context.Token),
                    answer: (_, receipt) => new Charged(receipt),
                    retry: Retry.UntilAcknowledged(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(5)))
                .Effect((EffectContext context, Booking step) =>
                        context.Ask(LedgerEntity.Definition.At(new EntityId(step.Ledger)), new Book(step.Receipt)),
                    answer: (_, reply) => reply));
}

public sealed record Call(string Node, string Run, string Delivery);

/// <summary>
/// The outside service. Each call writes a line to a file that every node can read, then waits until the test opens its
/// gate. So the test knows which node runs the step, and decides when each node gets its answer. The receipt names
/// the node that asked, so the test can see whose answer was recorded.
/// </summary>
public sealed class CardService(string node, DirectoryInfo shared)
{
    private string Calls => Path.Combine(shared.FullName, "calls");
    private string Gate(string name) => Path.Combine(shared.FullName, $"gate-{name}");

    public async Task<string> Charge(string run, string delivery, CancellationToken ct)
    {
        await File.AppendAllTextAsync(Calls, $"{node} {run} {delivery}\n", ct);
        while (!File.Exists(Gate("all")) && !File.Exists(Gate($"{node}-{run}"))) await Task.Delay(50, ct);
        return $"{node}:{delivery}";
    }

    public Task Answer(string callingNode, string run, CancellationToken ct) => File.WriteAllTextAsync(Gate($"{callingNode}-{run}"), "", ct);
    public Task AnswerAll(CancellationToken ct) => File.WriteAllTextAsync(Gate("all"), "", ct);

    public async Task<Call[]> ReadCalls(CancellationToken ct) => !File.Exists(Calls) ? [] :
        [.. (await File.ReadAllLinesAsync(Calls, ct)).Select(line => line.Split(' ')).Select(parts => new Call(parts[0], parts[1], parts[2]))];
}
