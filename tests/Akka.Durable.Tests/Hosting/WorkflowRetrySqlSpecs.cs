using Akka.Actor;
using Akka.Hosting;
using Akka.Persistence.Sql.Hosting;
using Akka.Reminders;
using LinqToDB;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class WorkflowRetrySqlSpecs
{
    [Fact]
    public async Task A_failed_attempt_and_its_deadline_survive_a_host_restart_and_the_retry_answers_once()
    {
        var ct = TestContext.Current.CancellationToken;
        var temporary = Directory.CreateTempSubdirectory("workflow-retry-");
        var database = Path.Combine(temporary.FullName, "journal.db");
        var blocked = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = new RetryProvider { Answer = (_, cancellation) => blocked.Task.WaitAsync(cancellation) };
        var second = new RetryProvider();
        try
        {
            DateTimeOffset? due;
            using (var one = await Host(database, first, ct))
            {
                var run = Ref(one);
                await run.Start(new AwaitInvoice("retry"), ct);
                var firstWake = (await run.GetStatusAsync(ct)).NextWake;
                blocked.SetException(new InvalidOperationException("not yet"));
                var waiting = await run.WaitForStatusAsync(s => s.NextWake is { } next && next < firstWake, ct);
                due = waiting.State.NextWake;
                Assert.Single(first.Attempts);
                await one.StopAsync(ct);
            }
            using (var two = await Host(database, second, ct))
            {
                var run = Ref(two);
                Assert.Equal(due, (await run.GetStatusAsync(ct)).NextWake);
                Assert.Empty(second.Attempts);
                var system = two.Services.GetRequiredService<ActorSystem>();
                var stored = Assert.Single((await system.ReminderClient().CreateClient(RetryingWorkflow.Definition.Name.Value, "retry")
                    .ListRemindersAsync(ct)).Reminders);
                stored.Deliver(system);
                Assert.Equal("17", await run.WaitForOutcome(ct));
                Assert.Equal(2, Assert.Single(second.Attempts).Attempt);
                Assert.Equal(Assert.Single(first.Attempts).Id, Assert.Single(second.Attempts).Id);
                await two.StopAsync(ct);
            }
            var final = new RetryProvider();
            using var three = await Host(database, final, ct);
            Assert.Equal("17", await Ref(three).WaitForOutcome(ct));
            Assert.Empty(final.Attempts);
            await three.StopAsync(ct);
        }
        finally
        {
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            temporary.Delete(recursive: true);
        }
    }

    private static WorkflowRunRef<AwaitInvoice, AwaitInvoiceSignal, string> Ref(IHost host) =>
        RetryingWorkflow.Definition.Ref(host.Services.GetRequiredService<ActorSystem>(), new WorkflowId("retry"));

    private static async Task<IHost> Host(string database, RetryProvider provider, CancellationToken ct)
    {
        var host = new HostBuilder().ConfigureServices(services =>
        {
            services.AddSingleton(provider);
            services.AddAkka("workflow-retry", builder => builder
                .WithSqlPersistence(connectionString: $"Data Source={database}", providerName: ProviderName.SQLiteMS)
                .WithLocalReminders(r => r.WithResolver(system => new DurableEntityReminderResolver(system)))
                .WithCustomSerializer(AwaitInvoiceSerializer.CreateSerializerDetails)
                .WithDurableWorkflow(RetryingWorkflow.Definition, options: EntityOptions.Default with { WorkTimeout = TimeSpan.FromSeconds(5) }));
        }).Build();
        await host.StartAsync(ct);
        return host;
    }
}
