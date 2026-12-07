using Akka.Actor;
using Akka.Cluster.Hosting;
using Akka.Durable.Steps;
using Akka.Durable.Tests.Hosting;
using Akka.Hosting;
using Akka.Persistence.Sql.Hosting;
using Akka.Reminders;
using Akka.Remote.Hosting;
using LinqToDB;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Steps;

internal sealed class StepSqlHost : IDisposable
{
    private readonly DirectoryInfo _directory = Directory.CreateTempSubdirectory("durable-steps-");
    private readonly CancellationTokenSource _timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
    private string Connection => $"Data Source={Path.Combine(_directory.FullName, "journal.db")}";

    public StepSqlHost() => _timeout.CancelAfter(TimeSpan.FromSeconds(45));

    public CancellationToken Ct => _timeout.Token;
    public SwitchableReminderStorage Reminders { get; } = new();

    public IHost Build(Action<AkkaConfigurationBuilder, ShardedHosting?> configure,
        Action<IServiceCollection>? register = null, bool sharded = false) =>
        new HostBuilder().ConfigureServices(services =>
        {
            services.AddDurableEntities();
            services.AddDurableEntityRecoveryHealthCheck();
            register?.Invoke(services);
            services.AddAkka("steps-sql", builder =>
            {
                if (sharded)
                    builder.WithRemoting("127.0.0.1", 0).WithClustering().AddStartup((system, _) =>
                    {
                        var cluster = Akka.Cluster.Cluster.Get(system);
                        cluster.Join(cluster.SelfAddress);
                    });
                builder.WithSqlPersistence(connectionString: Connection, providerName: ProviderName.SQLiteMS)
                    .WithLocalReminders(r => r.WithStorage(_ => Reminders)
                        .WithResolver(system => new DurableEntityReminderResolver(system)))
                    .WithCustomSerializer(StepSampleSerializer.CreateSerializerDetails);
                configure(builder, sharded ? new ShardedHosting() : null);
            });
        }).Build();

    public async Task<IHost> Start(Action<AkkaConfigurationBuilder, ShardedHosting?> configure,
        Action<IServiceCollection>? register = null, bool sharded = false)
    {
        var host = Build(configure, register, sharded);
        try
        {
            await host.StartAsync(Ct);
            if (sharded)
            {
                var cluster = Akka.Cluster.Cluster.Get(System(host));
                await cluster.JoinAsync(cluster.SelfAddress, Ct);
            }
            return host;
        }
        catch
        {
            host.Dispose();
            throw;
        }
    }

    public static ActorSystem System(IHost host) => host.Services.GetRequiredService<ActorSystem>();

    public IDurableEntityRef<StepCommand, StepState, StepEvent> State(IHost host, string flow, string id) =>
        new EntityRef<StepCommand, StepState, StepEvent>(new EntityId(id), StepHosting.Route(System(host), flow),
            System(host), HeaderPropagation.None);

    public Task<IReadOnlyList<ScheduledReminder>> Stored(string flow, string id) =>
        Reminders.GetRemindersForEntityAsync(new ReminderEntity(flow, id), ct: Ct);

    public void SetRejectMoves(bool reject)
    {
        using var connection = new SqliteConnection(Connection);
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = reject
            ? """
              CREATE TRIGGER reject_step_moves BEFORE INSERT ON journal
              WHEN NEW.manifest = 'durable-step-moved-v1'
              BEGIN SELECT RAISE(ABORT, 'Step move refused.'); END;
              """
            : "DROP TRIGGER reject_step_moves";
        command.ExecuteNonQuery();
    }

    public string[] Journal(string flow, string id)
    {
        using var connection = new SqliteConnection(Connection);
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT manifest FROM journal WHERE persistence_id = $id ORDER BY rowid";
        command.Parameters.AddWithValue("$id", EntityOptions.DefaultPersistenceIdFactory(new EntityId(id), new EntityTypeName(flow)));
        using var reader = command.ExecuteReader();
        var rows = new List<string>();
        while (reader.Read()) rows.Add(reader.GetString(0));
        return [.. rows];
    }

    public async Task<string> WaitForBackoff(IHost host, string flow, string id)
    {
        var health = host.Services.GetRequiredService<HealthCheckService>();
        using var polling = new PeriodicTimer(TimeSpan.FromMilliseconds(20));
        do
        {
            var report = await health.CheckHealthAsync(check => check.Name == "akka-durable-entity-recovery", Ct);
            if (report.Entries["akka-durable-entity-recovery"].Data.TryGetValue("entities", out var data) &&
                data is IReadOnlyDictionary<string, string>[] entities &&
                entities.FirstOrDefault(entry => entry["entityType"] == flow && entry["entityId"] == id) is { } entry)
            {
                Assert.Equal(HealthStatus.Unhealthy, report.Status);
                return entry["error"];
            }
        } while (await polling.WaitForNextTickAsync(Ct));

        throw new InvalidOperationException("The health check did not report the run.");
    }

    public void Dispose()
    {
        _timeout.Dispose();
        SqliteConnection.ClearAllPools();
        _directory.Delete(recursive: true);
    }
}
