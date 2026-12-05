using Akka.Durable;
using Akka.Serialization.V2;
using CollectionTurn = Akka.Durable.Transition<RenewalBilling.CollectionState, RenewalBilling.CollectionEnd>;

namespace RenewalBilling;

[AkkaSerializable(Manifest = "renewal-paid-signal-v1", AllowEmpty = true)]
public sealed record Paid : IWire;
[AkkaSerializable(Manifest = "renewal-close-signal-v1", AllowEmpty = true)]
public sealed record ClosedWithoutCharge : IWire;
[AkkaSerializable(Manifest = "renewal-void-signal-v1", AllowEmpty = true)]
public sealed record VoidRequested : IWire;

[AkkaSerializable(Manifest = "renewal-collection-signal-v1")]
public readonly union CollectionSignal(Paid, ClosedWithoutCharge, VoidRequested) : IWire;

public enum Phase { Beginning, Collecting, Stopping, Settling }

[AkkaSerializable(Manifest = "renewal-collection-state-v1")]
public sealed record CollectionState([property: AkkaField(0)] Phase Phase) : IWire;

public static class CardCollection
{
    public static readonly AwaitWorkflow<Bill, CollectionState, CollectionSignal, CollectionEnd> Flow =
        new(new WorkflowTypeName("card-collection"), _ => new CollectionState(Phase.Beginning),
            Run, _ => new VoidRequested(), onSignal: DecideSignal);

    public static async Task<CollectionTurn> Run(CollectionState state,
        WorkflowAwaitContext<Bill, CollectionState, CollectionSignal, CollectionEnd> flow)
    {
        var bill = flow.Input;
        var intent = new EntityId(bill.Invoice);
        switch (state.Phase)
        {
            case Phase.Beginning:
                return await AfterAsk(await flow.Ask(intent, new BeginCharge(bill)), Phase.Collecting);
            case Phase.Stopping:
                return await AfterAsk(await flow.Ask(intent, new StopCharge(bill)), Phase.Settling);
            case Phase.Collecting:
            case Phase.Settling:
                return DecideSignal(state, null, await flow.Receive());
            default:
                throw new InvalidOperationException($"Unknown stored collection phase {state.Phase}.");
        }

        async Task<CollectionTurn> AfterAsk(WorkflowAskResult<Ack> result, Phase next)
        {
            return result switch
            {
                WorkflowReplied<Ack> reply when reply.Reply.Accepted => flow.Next(new(next)),
                WorkflowReplied<Ack> => flow.Finish(new(CollectionOutcome.NeedsAttention)),
                WorkflowUnanswered unknown => await Retry(unknown)
            };
        }

        async Task<CollectionTurn> Retry(WorkflowUnanswered unknown)
        {
            var deadline = unknown.ObservedAt + TimeSpan.FromSeconds(3);
            while (true)
            {
                CollectionTurn turn = (await flow.ReceiveUntil(deadline)) switch
                {
                    // Retry the same identified attempt only if the deadline wins.
                    WorkflowReceiveElapsed => flow.Next(state),
                    WorkflowSignalReceived<CollectionSignal> received => DecideSignal(state, null, received.Signal)
                };
                if (turn.Value is not StayTransition) return turn;
            }
        }
    }

    // The same financial rule decides a live signal and one accepted before the workflow could finish.
    private static CollectionTurn DecideSignal(CollectionState state, CollectionEnd? proposed, CollectionSignal signal) =>
        signal switch
        {
            Paid => new FinishTransition<CollectionEnd>(new(CollectionOutcome.Paid)),
            ClosedWithoutCharge when proposed?.Outcome == CollectionOutcome.Paid => new StayTransition(),
            ClosedWithoutCharge => new FinishTransition<CollectionEnd>(new(CollectionOutcome.Closed)),
            VoidRequested when proposed is not null || state.Phase == Phase.Stopping => new StayTransition(),
            VoidRequested when state.Phase == Phase.Settling => new NextTransition<CollectionState>(state),
            VoidRequested => new NextTransition<CollectionState>(new(Phase.Stopping))
        };
}
