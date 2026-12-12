using Akka.Event;
using Akka.MultiNode.TestAdapter;
using Akka.Remote.Transport;
using Xunit;

namespace Akka.Durable.Tests.MultiNode;

public sealed class SplitBrainSpec : DurableMultiNodeSpec
{
    public SplitBrainSpec() : this(new DurableMultiNodeConfig()) { }
    private SplitBrainSpec(DurableMultiNodeConfig config) : base(config, typeof(SplitBrainSpec)) { }

    [MultiNodeFact(Timeout = 240_000)]
    public async Task A_run_continues_on_one_side_only_when_its_node_is_cut_off()
    {
        await StartCluster();
        await RunOnAsync(() => Run("split").Start(new Charge("split", 1), Ct), Config.Controller);
        var isolated = await FirstCaller();
        var others = Roles.Where(role => role != isolated).ToArray();
        await EnterBarrierAsync("step-runs");

        // The isolated node still reaches the database, as it does when only the cluster network fails.
        await RunOnAsync(async () =>
        {
            foreach (var other in others)
                await TestConductor.BlackholeAsync(isolated, other, ThrottleTransportAdapter.Direction.Both);
        }, Config.Controller);
        await EnterBarrierAsync("split");

        // The call on the isolated node still runs. It ends only after another node has taken the run over.
        await RunOnAsync(async () =>
        {
            while (Cards.ReadCalls().Count < 2) await Task.Delay(100, Ct);
            Cards.OpenGate();
            var outcome = await Run("split").WaitForOutcome(Ct);
            Assert.Equal($"receipt-{Cards.ReadCalls()[0].Delivery}", outcome.Receipt);
        }, Config.Controller);

        // The smaller side downs itself, and the larger side removes it.
        if (Myself == isolated)
            while (!Cluster.IsTerminated) await Task.Delay(200, Ct);
        else
            await AwaitRemoved(isolated);
        await EnterBarrierAsync("decided");

        await RunOnAsync(async () =>
        {
            foreach (var other in others)
                await TestConductor.PassThroughAsync(isolated, other, ThrottleTransportAdapter.Direction.Both);

            // Give a second owner time to show itself after the network heals.
            await Task.Delay(TimeSpan.FromSeconds(10), Ct);
            var calls = Cards.ReadCalls();
            Log.Warning("RESULT service calls: {0}", string.Join(", ", calls));
            Assert.Equal(2, calls.Count);
            Assert.NotEqual(isolated.Name, calls[1].Node);
            Assert.Equal(calls[0].Delivery, calls[1].Delivery);
            Assert.Equal(1, await ReceiptsFor("split"));
            Assert.Equal(others.Length, Cluster.State.Members.Count);
        }, Config.Controller);
        await EnterBarrierAsync("finished");
    }
}
