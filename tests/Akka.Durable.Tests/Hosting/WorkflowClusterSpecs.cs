// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using Akka.Actor;
using Akka.Cluster.Hosting;
using Akka.Hosting;
using Akka.Persistence.Sql.Hosting;
using Akka.Reminders;
using Akka.Remote.Hosting;
using LinqToDB;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class WorkflowClusterSpecs
{
    [Fact]
    public async Task A_sharded_wait_moves_to_the_second_node_and_keeps_the_first_nodes_answer()
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        var scratch = Directory.CreateTempSubdirectory("workflow-cluster-");
        var database = Path.Combine(scratch.FullName, "journal.db");
        var first = new AwaitPriceService(Task.FromResult(17));
        var second = new AwaitPriceService(Task.FromResult(19));
        var id = new WorkflowId("invoice-17");
        try
        {
            using var one = await Host(database, first, seed: null, ct);
            var systemOne = one.Services.GetRequiredService<ActorSystem>();
            var clusterOne = Akka.Cluster.Cluster.Get(systemOne);
            await clusterOne.JoinAsync(clusterOne.SelfAddress, ct);
            var target = ClusterWaitWorkflow.Definition.Ref(systemOne, id);
            Assert.IsType<Started>((await target.Start(new AwaitInvoice(id.Value), ct)).Value);
            var waiting = (await target.WaitForStatusAsync(status => status.Step == 3 && status.NextWake.HasValue, ct)).State;
            Assert.Equal(17, waiting.History[0].ReadAnswer());
            Assert.Single(first.Deliveries);

            using var two = await Host(database, second, clusterOne.SelfAddress, ct);
            var systemTwo = two.Services.GetRequiredService<ActorSystem>();
            var clusterTwo = Akka.Cluster.Cluster.Get(systemTwo);
            await clusterTwo.JoinAsync(clusterOne.SelfAddress, ct);
            Assert.NotEqual(clusterOne.SelfAddress, clusterTwo.SelfAddress);
            var relocated = ClusterWaitWorkflow.Definition.Ref(systemTwo, id);
            var fromOtherNode = (await relocated.WaitForStatusAsync(status => status.Step == 3 && status.NextWake.HasValue, ct)).State;
            Assert.Equal(waiting.NextWake, fromOtherNode.NextWake);
            Assert.Empty(second.Deliveries);

            await one.StopAsync(ct);
            var afterMove = await relocated.GetStatusAsync(ct);
            Assert.Equal(waiting.NextWake, afterMove.NextWake);
            Assert.Equal(3, afterMove.Step);
            Assert.Equal(WorkflowSignalStatus.Accepted, await relocated.Signal(new AwaitVoid("paid", "collections"), "paid-17", ct));
            var finished = (await relocated.WaitForStatusAsync(status => status.State == WorkflowRunState.Finished, ct)).State;
            Assert.Equal("17/19/paid", finished.Outcome);
            Assert.Equal(["paid-17"], finished.ConsumedSignals);
            Assert.Single(first.Deliveries);
            Assert.Single(second.Deliveries);
            await two.StopAsync(ct);
        }
        finally
        {
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            scratch.Delete(recursive: true);
        }
    }

    private static async Task<IHost> Host(string database, AwaitPriceService price, Address? seed, CancellationToken ct)
    {
        var host = new HostBuilder().ConfigureServices(services =>
        {
            services.AddSingleton<IAwaitPrice>(price);
            services.AddAkka("workflow-cluster", builder => builder
                .WithRemoting("localhost", 0).WithClustering().AddStartup((system, _) =>
                {
                    var cluster = Akka.Cluster.Cluster.Get(system);
                    cluster.Join(seed ?? cluster.SelfAddress);
                })
                .WithSqlPersistence(connectionString: $"Data Source={database}", providerName: ProviderName.SQLiteMS)
                .WithLocalReminders(reminders => reminders.WithResolver(system => new DurableEntityReminderResolver(system)))
                .WithCustomSerializer(AwaitInvoiceSerializer.CreateSerializerDetails)
                .WithDurableWorkflow(ClusterWaitWorkflow.Definition, new ShardedHosting()));
        }).Build();
        await host.StartAsync(ct);
        return host;
    }
}

public sealed class ClusterWaitWorkflow(IAwaitPrice price) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<ClusterWaitWorkflow>("cluster-wait-workflow");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var first = await ctx.Call(() => price.Read(input.Id, Durable.Delivery, Durable.Token));
        var waited = await ctx.Wait(until: ctx.Now.AddHours(1));
        var second = await ctx.Call(() => price.Read(input.Id, Durable.Delivery, Durable.Token));
        return waited switch
        {
            WorkflowSignal<AwaitInvoiceSignal> signal => signal.Signal switch
            {
                AwaitVoid closed => $"{first}/{second}/{closed.Reason}",
            },
            WorkflowDeadline => "deadline",
        };
    }
}
