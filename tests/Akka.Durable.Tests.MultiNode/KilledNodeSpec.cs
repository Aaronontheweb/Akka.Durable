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
        await RunOnAsync(() => Run("killed").Start(new Charge("killed", "killed"), Ct), Config.Controller);

        // The service call is still running on this node when the process ends.
        var victim = RoleNamed((await AwaitCalls(calls => calls.Length > 0))[0].Node);
        if (Myself == victim) await Task.Delay(Timeout.InfiniteTimeSpan, Ct);

        await RunOnAsync(async () =>
        {
            await TestConductor.ExitAsync(victim, 0, Ct);
            var killed = DateTime.UtcNow;
            await Cards.AnswerAll(Ct);

            var outcome = await Run("killed").WaitForOutcome(Ct);
            Log.Warning("RESULT finished {0:F1} s after the kill", (DateTime.UtcNow - killed).TotalSeconds);

            var calls = await Cards.ReadCalls(Ct);
            Assert.Equal(2, calls.Length);
            Assert.NotEqual(victim.Name, calls[1].Node);
            Assert.Equal(calls[0].Delivery, calls[1].Delivery);
            Assert.Equal($"{calls[1].Node}:{calls[1].Delivery}", outcome.Receipt);
            Assert.Equal([outcome.Receipt], await Receipts("killed"));
        }, Config.Controller);

        await AwaitRemoved(victim);
        await EnterBarrierAsync(Ct, "finished");
    }
}
