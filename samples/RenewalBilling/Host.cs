using System.Text.Json;
using Akka.Durable;
using Akka.Hosting;
using Akka.Persistence.Sql.Hosting;
using Akka.Reminders;
using Akka.Reminders.Sqlite;
using Akka.Reminders.Sqlite.Configuration;
using LinqToDB;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace RenewalBilling;

internal static class Program
{
    public static async Task Main(string[] args)
    {
        if (args.Length != 1)
        {
            Console.Error.WriteLine("Pass a directory for the local SQLite databases.");
            Environment.ExitCode = 2;
            return;
        }
        var dir = Path.GetFullPath(args[0]);
        Directory.CreateDirectory(dir);
        if (!File.Exists(Path.Combine(dir, "mode"))) File.WriteAllText(Path.Combine(dir, "mode"), "normal");
        var outside = new ExternalSystems(dir);
        outside.Initialize();
        var invoiceDefinition = BillingHost.Invoices;
        var intentDefinition = File.Exists(Path.Combine(dir, "lose-begin-reply"))
            ? BillingHost.Intents with { Decide = LoseBeginReply }
            : BillingHost.Intents;
        if (File.Exists(Path.Combine(dir, "lose-begin-command")))
            intentDefinition = BillingHost.Intents with { Decide = (state, command, ctx) =>
                command.Value is BeginCharge ? ctx.Ignore() : BillingHost.Intents.Decide(state, command, ctx) };
        if (File.Exists(Path.Combine(dir, "prune")))
            invoiceDefinition = invoiceDefinition with { Options = EntityOptions.Default with {
                SnapshotEvery = 1, KeepSnapshots = 1, DeleteEventsOnSnapshot = true
            } };
        using var host = new HostBuilder().ConfigureLogging(b => b.ClearProviders().AddConsole().SetMinimumLevel(LogLevel.Error))
            .ConfigureServices(s =>
            {
                s.AddDurableEntities();
                s.AddSingleton(outside);
                BillingHost.Register(s, singleGrantAttempt: File.Exists(Path.Combine(dir, "single-grant-attempt")));
                s.AddAkka("billing", b =>
                {
                    b.WithSqlPersistence($"Data Source={Path.Combine(dir,"actors.db")}", ProviderName.SQLiteMS)
                    .WithLocalReminders(r => r.WithStorage(sys => new SqliteReminderStorage(
                        SqliteReminderStorageSettings.Create($"Data Source={Path.Combine(dir,"reminders.db")}"), sys))
                        .WithResolver(sys => new DurableEntityReminderResolver(sys)))
                    .WithCustomSerializer(WireSerializer.CreateSerializerDetails)
                    .WithDurableWorkflow(CardCollection.Flow)
                    .WithDurableEntity(invoiceDefinition)
                    .WithDurableEntity(intentDefinition);
                });
            }).Build();
        await host.StartAsync();
        Console.WriteLine("@ready");
        while (await Console.In.ReadLineAsync() is { } line)
        {
            try
            {
                var words = line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
                if (words.Length is < 2 or > 3)
                    throw new ArgumentException("Usage: issue|void|webhook|status INVOICE [ATTEMPT]");
                var id = words[1];
                var bill = new Bill(id, words.Length > 2 ? words[2] : id + "-1", 4900, "2027-01-01");
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(8));
                var ct = timeout.Token;
                var invoice = host.Services.GetRequiredService<IDurableEntityRefs<InvoiceCommand, InvoiceState, InvoiceEvent>>().Get(new EntityId(id));
                var intent = host.Services
                    .GetRequiredService<IDurableEntityRefs<IntentCommand, IntentState, IntentEvent>>().Get(new EntityId(id));
                var flow = CardCollection.Flow.Get(host.Services, new WorkflowId(id));
                object? result;
                switch (words[0])
                {
                    case "issue": result = await invoice.Ask(new Issue(bill), ct); break;
                    case "void": result = (await invoice.Ask(new RequestVoid(bill), ct)).Status.ToString(); break;
                    case "webhook": intent.Tell(new ProcessorResult(bill, true)); result = "sent"; break;
                    case "status":
                        var f = (await flow.GetStateAsync(ct)).State.Value;
                        result = new {
                            invoice = (await invoice.GetStateAsync(ct)).State.Status.ToString(),
                            intent = (await intent.GetStateAsync(ct)).State.Status.ToString(),
                            flow = f switch {
                                WorkflowFinished<CollectionEnd> end => end.Outcome.Outcome.ToString(),
                                WorkflowRunning<CollectionState> run => run.State.Phase.ToString(),
                                _ => "NotStarted"
                            }
                        };
                        break;
                    default: throw new ArgumentException(words[0]);
                }
                Console.WriteLine("@" + JsonSerializer.Serialize(result));
            }
            catch (Exception ex) { Console.WriteLine("@" + JsonSerializer.Serialize(new { error = ex.ToString() })); }
        }
        await host.StopAsync();
    }

    // Keep the accepted event and processor effect. Only the caller's reply is lost.
    private static Decision<IntentCommand, IntentEvent> LoseBeginReply(IntentState state, IntentCommand command,
        DecisionContext<IntentState, IntentCommand, IntentEvent> context)
    {
        var decision = BillingHost.Intents.Decide(state, command, context);
        return command.Value is BeginCharge && decision.Value is Handled<IntentCommand, IntentEvent> handled
            ? handled with { Effects = [.. handled.Effects.Where(effect => effect.Value is not ReplyEffect)] }
            : decision;
    }
}
