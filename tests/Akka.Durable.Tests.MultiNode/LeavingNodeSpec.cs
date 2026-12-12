using Akka.Actor;
using Akka.Event;
using Akka.MultiNode.TestAdapter;
using Xunit;

namespace Akka.Durable.Tests.MultiNode;

public sealed class LeavingNodeSpec : DurableMultiNodeSpec
{
    public LeavingNodeSpec() : this(new DurableMultiNodeConfig()) { }
    private LeavingNodeSpec(DurableMultiNodeConfig config) : base(config, typeof(LeavingNodeSpec)) { }

    [MultiNodeFact(Timeout = 240_000)]
    public async Task A_step_finishes_when_its_node_leaves_the_cluster()
    {
        await StartCluster();
        await RunOnAsync(() => Run("leaving").Start(new Charge("leaving", 1), Ct), Config.Controller);
        var leaver = await FirstCaller();
        await EnterBarrierAsync("step-runs");

        await RunOnAsync(() =>
        {
            _ = CoordinatedShutdown.Get(Sys).Run(CoordinatedShutdown.ClusterLeavingReason.Instance);
            return Task.CompletedTask;
        }, leaver);

        await RunOnAsync(async () =>
        {
            var left = DateTime.UtcNow;
            // The service answers while the node leaves, as it does in a rolling deployment.
            await Task.Delay(TimeSpan.FromSeconds(2), Ct);
            Cards.OpenGate();

            var outcome = await Run("leaving").WaitForOutcome(Ct);
            var calls = Cards.ReadCalls();
            Log.Warning("RESULT finished {0:F1} s after the node began to leave, with {1} service call(s)",
                (DateTime.UtcNow - left).TotalSeconds, calls.Count);

            // The leaving node may finish the call, or another node may make it again with the same delivery ID.
            Assert.Single(calls.Select(call => call.Delivery).Distinct());
            Assert.Equal($"receipt-{calls[0].Delivery}", outcome.Receipt);
            Assert.Equal(1, await ReceiptsFor("leaving"));
        }, Config.Controller);

        if (Myself != leaver) await AwaitRemoved(leaver);
        await EnterBarrierAsync("finished");
    }
}
