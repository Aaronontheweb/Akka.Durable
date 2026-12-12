using Akka.Actor;
using Akka.Durable;
using Akka.Durable.CrashHost;
using Akka.Hosting;
using Akka.Persistence.Sql.Hosting;
using LinqToDB;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var provider = new CrashProvider(args[1], args[2] == "block-provider");
using var host = new HostBuilder().ConfigureServices(services =>
{
    services.AddDurableEntities();
    services.AddSingleton(provider);
    services.AddAkka("step-crash-host", builder => builder
        .WithSqlPersistence(connectionString: $"Data Source={args[0]}", providerName: ProviderName.SQLiteMS)
        .WithDurableEntityReminders()
        .WithCustomSerializer(CrashSerializer.CreateSerializerDetails)
        .WithDurableEntity(CrashEntity.Definition)
        .WithStepWorkflow(CrashWorkflow.Definition,
            options: EntityOptions.Default with { WorkTimeout = TimeSpan.FromSeconds(1) }));
}).Build();

using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
var ct = timeout.Token;
await host.StartAsync(ct);
var system = host.Services.GetRequiredService<ActorSystem>();
var run = CrashWorkflow.Definition.Ref(system, new WorkflowId("order"));
var entity = host.Services.GetRequiredService<IDurableEntityRefs<Confirm, ReplyCount, Replied>>().Get(new EntityId("order"));

Console.WriteLine("READY");
while (await Console.In.ReadLineAsync(ct) is { } command)
{
    object? reply = command switch
    {
        "start" => (await run.Start(new StartCharge(), ct)).Value?.GetType().Name,
        "provider-called" => await Called(),
        "charged" => (await run.WaitForStatusAsync(status => status.Step.Value is Charged, ct)).State.Step.Value?.GetType().Name,
        "signal" => await run.Signal(new Approve("approved"), "approve-once", ct),
        "new-signal" => await run.Signal(new Approve("approved"), "approve-new", ct),
        "outcome" => (await run.WaitForOutcome(ct)).Value,
        "entity-replies" => (await entity.GetStateAsync(ct)).State.Count,
        _ => throw new ArgumentException($"Unknown command {command}."),
    };
    Console.WriteLine($"REPLY {reply}");
}

await host.StopAsync(ct);

async Task<string> Called()
{
    await provider.Called.Task.WaitAsync(ct);
    return "called";
}
