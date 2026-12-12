using Akka.Event;
using Akka.MultiNode.TestAdapter;
using Xunit;

namespace Akka.Durable.Tests.MultiNode;

public sealed class KilledSchedulerSpec : DurableMultiNodeSpec
{
    private static readonly string[] Runs = [.. Enumerable.Range(1, 9).Select(n => $"timer-{n}")];

    public KilledSchedulerSpec() : this(new DurableMultiNodeConfig()) { }
    private KilledSchedulerSpec(DurableMultiNodeConfig config) : base(config, typeof(KilledSchedulerSpec)) { }

    [MultiNodeFact(Timeout = 240_000)]
    public async Task Timers_fire_after_the_node_that_schedules_them_is_killed()
    {
        await StartCluster();

        // The first worker is the oldest, so it runs the reminder scheduler. It also hosts some of the runs.
        var victim = Config.First;
        if (Myself == victim) await Task.Delay(Timeout.InfiniteTimeSpan, Ct);

        await RunOnAsync(async () =>
        {
            Cards.OpenGate();
            foreach (var run in Runs) await Run(run).Start(new Charge(run, 40), Ct);
            foreach (var run in Runs) await Run(run).WaitForStatusAsync(status => status.Step.Value is Waiting, Ct);
            var waiting = DateTime.UtcNow;

            await TestConductor.ExitAsync(victim, 0, Ct);
            await Task.WhenAll(Runs.Select(run => Run(run).WaitForOutcome(Ct)));
            var elapsed = DateTime.UtcNow - waiting;
            Log.Warning("RESULT all 40 s timers had fired and finished after {0:F1} s", elapsed.TotalSeconds);

            // The runs were still waiting when the scheduler's node was killed, so another scheduler fired the timers.
            Assert.True(elapsed > TimeSpan.FromSeconds(30), $"The timers fired after {elapsed}.");
            Assert.Equal(Runs.Length, Cards.ReadCalls().Count);
            foreach (var run in Runs) Assert.Equal(1, await ReceiptsFor(run));
        }, Config.Controller);

        await AwaitRemoved(victim);
        await EnterBarrierAsync("finished");
    }
}
