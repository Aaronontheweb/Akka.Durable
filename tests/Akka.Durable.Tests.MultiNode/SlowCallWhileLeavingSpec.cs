using Akka.Actor;
using Akka.Event;
using Akka.MultiNode.TestAdapter;
using Xunit;

namespace Akka.Durable.Tests.MultiNode;

public sealed class SlowCallWhileLeavingSpec : DurableMultiNodeSpec
{
    public SlowCallWhileLeavingSpec() : this(new DurableMultiNodeConfig()) { }
    private SlowCallWhileLeavingSpec(DurableMultiNodeConfig config) : base(config, typeof(SlowCallWhileLeavingSpec)) { }

    [MultiNodeFact(Timeout = 240_000)]
    public async Task A_call_that_outlasts_the_shutdown_is_made_again_and_recorded_once()
    {
        await StartCluster();
        await RunOnAsync(() => Run("slow").Start(new Charge("slow", "slow"), Ct), Config.Controller);
        var leaver = RoleNamed((await AwaitCalls(calls => calls.Length > 0))[0].Node);
        await EnterBarrierAsync(Ct, "step-runs");

        // The service does not answer, so the node reaches the end of its shutdown with the call still open.
        await RunOnAsync(async () =>
        {
            var left = DateTime.UtcNow;
            await CoordinatedShutdown.Get(Sys).Run(CoordinatedShutdown.ClusterLeavingReason.Instance);
            Log.Warning("RESULT the shutdown took {0:F1} s", (DateTime.UtcNow - left).TotalSeconds);
        }, leaver);

        await RunOnAsync(async () =>
        {
            var left = DateTime.UtcNow;
            var outcome = Run("slow").WaitForOutcome(Ct);
            await AwaitCalls(calls => calls.Any(call => call.Node != leaver.Name));
            Log.Warning("RESULT another node made the call {0:F1} s after the node began to leave", (DateTime.UtcNow - left).TotalSeconds);

            // The old node gets its answer too. Its entity has stopped, so that answer must change nothing.
            await Cards.Answer(leaver.Name, "slow", Ct);
            await Task.Delay(TimeSpan.FromSeconds(2), Ct);
            await Cards.AnswerAll(Ct);

            var receipt = (await outcome).Receipt;
            var calls = await Cards.ReadCalls(Ct);
            Log.Warning("RESULT receipt {0}, calls {1}, journal {2}", receipt, string.Join(" ", calls.Select(call => call.Node)),
                string.Join(" ", await Journal("slow")));
            Assert.Single(calls.Select(call => call.Delivery).Distinct());
            Assert.Equal([receipt], await Receipts("slow"));
        }, Config.Controller);

        if (Myself != leaver) await AwaitRemoved(leaver);
        await EnterBarrierAsync(Ct, "finished");
    }
}
