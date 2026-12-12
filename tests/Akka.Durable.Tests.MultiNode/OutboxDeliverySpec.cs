using Akka.Actor;
using Akka.Event;
using Akka.MultiNode.TestAdapter;
using Xunit;

namespace Akka.Durable.Tests.MultiNode;

/// <summary>
/// Many runs each send one receipt to a shared ledger, while one node is killed and another leaves. The ledgers must hold
/// every receipt, and hold it once.
/// </summary>
public sealed class OutboxDeliverySpec : DurableMultiNodeSpec
{
    // Started over 80 seconds. The kill comes after 20, and the cluster needs about 45 more to remove the node.
    private const int Count = 200;
    private static readonly string[] Ledgers = ["l1", "l2", "l3"];

    public OutboxDeliverySpec() : this(new DurableMultiNodeConfig()) { }
    private OutboxDeliverySpec(DurableMultiNodeConfig config) : base(config, typeof(OutboxDeliverySpec)) { }

    [MultiNodeFact(Timeout = 240_000)]
    public async Task Every_receipt_arrives_once_while_nodes_are_killed_and_leave()
    {
        await StartCluster();

        // The first worker is the oldest: it runs the reminder scheduler and the shard coordinators.
        if (Myself == Config.First) await Task.Delay(Timeout.InfiniteTimeSpan, Ct);

        // The second leaves once the cluster has removed the first.
        await RunOnAsync(async () =>
        {
            await AwaitRemoved(Config.First);
            _ = CoordinatedShutdown.Get(Sys).Run(CoordinatedShutdown.ClusterLeavingReason.Instance);
        }, Config.Second);

        await RunOnAsync(async () =>
        {
            await Cards.AnswerAll(Ct);
            var runs = Enumerable.Range(0, Count).Select(n => $"run-{n}").ToArray();
            var work = new List<Task<Paid>>();
            for (var n = 0; n < runs.Length; n++)
            {
                // Runs start before, between and after the two stops.
                if (n == 50) await TestConductor.ExitAsync(Config.First, 0, Ct);
                work.Add(StartAndWait(runs[n], Ledgers[n % Ledgers.Length]));
                await Task.Delay(400, Ct);
            }

            var outcomes = await Task.WhenAll(work);
            var calls = await Cards.ReadCalls(Ct);
            Log.Warning("RESULT {0} runs finished with {1} service calls", outcomes.Length, calls.Length);
            for (var l = 0; l < Ledgers.Length; l++)
            {
                var expected = outcomes.Where((_, n) => n % Ledgers.Length == l).Select(paid => paid.Receipt).Order();
                Assert.Equal(expected, (await Receipts(Ledgers[l])).Order());
            }
        }, Config.Controller);

        if (Myself != Config.Second) await AwaitRemoved(Config.Second);
        await EnterBarrierAsync(Ct, "finished");
    }

    // A start can fail, or get no reply, while its shard moves. Starting a run again does not start it twice.
    private async Task<Paid> StartAndWait(string run, string ledger)
    {
        while (true)
        {
            try
            {
                using var attempt = CancellationTokenSource.CreateLinkedTokenSource(Ct);
                attempt.CancelAfter(TimeSpan.FromSeconds(10));
                await Run(run).Start(new Charge(run, ledger), attempt.Token);
                return await Run(run).WaitForOutcome(Ct);
            }
            catch (Exception error) when (!Ct.IsCancellationRequested)
            {
                Log.Info("Trying {0} again: {1}", run, error.Message);
                await Task.Delay(500, Ct);
            }
        }
    }
}
