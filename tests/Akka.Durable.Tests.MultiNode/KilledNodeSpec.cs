using Akka.Event;
using Akka.MultiNode.TestAdapter;
using Xunit;

namespace Akka.Durable.Tests.MultiNode;

public sealed class KilledNodeSpec : DurableMultiNodeSpec
{
    public KilledNodeSpec() : this(new DurableMultiNodeConfig()) { }
    private KilledNodeSpec(DurableMultiNodeConfig config) : base(config, typeof(KilledNodeSpec)) { }

    [MultiNodeFact(Timeout = 240_000)]
    public async Task Another_node_finishes_the_step_of_a_killed_node()
    {
        await StartCluster();
        await RunOnAsync(() => Run("killed").Start(new Charge("killed", 1), Ct), Config.Controller);

        // The service call is still running on this node when the process ends.
        var victim = await FirstCaller();
        if (Myself == victim) await Task.Delay(Timeout.InfiniteTimeSpan, Ct);

        await RunOnAsync(async () =>
        {
            await TestConductor.ExitAsync(victim, 0, Ct);
            var killed = DateTime.UtcNow;
            Cards.OpenGate();

            var outcome = await Run("killed").WaitForOutcome(Ct);
            Log.Warning("RESULT finished {0:F1} s after the kill", (DateTime.UtcNow - killed).TotalSeconds);

            var calls = Cards.ReadCalls();
            Assert.Equal(2, calls.Count);
            Assert.NotEqual(victim.Name, calls[1].Node);
            Assert.Equal(calls[0].Delivery, calls[1].Delivery);
            Assert.Equal($"receipt-{calls[0].Delivery}", outcome.Receipt);
            Assert.Equal(1, await ReceiptsFor("killed"));
        }, Config.Controller);

        await AwaitRemoved(victim);
        await EnterBarrierAsync("finished");
    }
}
