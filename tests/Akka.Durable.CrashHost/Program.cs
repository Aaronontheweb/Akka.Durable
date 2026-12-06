using Akka.Actor;
using Akka.Durable;
using Akka.Durable.CrashHost;
using Akka.Hosting;
using Akka.Persistence;
using Akka.Persistence.Hosting;
using Akka.Persistence.Journal;
using Akka.Persistence.Sql.Hosting;
using Akka.Reminders;
using LinqToDB;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var provider = new CrashProvider(args[1], args[2] == "block-provider");
CrashChildInboxGate.Path = args[1] + ".child-delivery";
using var host = new HostBuilder().ConfigureServices(services =>
{
    services.AddDurableEntities();
    services.AddSingleton<ICrashProvider>(provider);
    services.AddAkka("workflow-crash-host", builder => builder
        .WithSqlPersistence(connectionString: $"Data Source={args[0]}", providerName: ProviderName.SQLiteMS,
            journalBuilder: journal =>
            {
                if (args[2] == "block-child") journal.AddWriteEventAdapter<CrashChildInboxGate>("block-child-inbox", [typeof(RunChildFinished)]);
            })
        .WithLocalReminders(reminders => reminders.WithResolver(system => new DurableEntityReminderResolver(system)))
        .WithCustomSerializer(CrashSerializer.CreateSerializerDetails)
        .WithDurableEntity(CrashEntity.Definition)
        .WithDurableWorkflow(CrashWorkflow.Definition)
        .WithDurableWorkflow(CrashParent.Definition)
        .WithDurableWorkflow(CrashChild.Definition));
}).Build();
using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
var ct = timeout.Token;
await host.StartAsync(ct);
var system = host.Services.GetRequiredService<ActorSystem>();
var runId = new WorkflowId("order");
var run = CrashWorkflow.Definition.Ref(system, runId);
var parent = CrashParent.Definition.Ref(system, runId);
var child = CrashChild.Definition.Ref(system, new WorkflowId(ChildAddress.IdFor(CrashParent.Definition.Name.Value, runId.Value, 1)));
var entity = host.Services.GetRequiredService<IDurableEntityRefs<CrashCommand, ReplyCount, Replied>>().Get(new EntityId(runId.Value));

Console.WriteLine("READY");
while (await Console.In.ReadLineAsync(ct) is { } command)
{
    object? reply = command switch
    {
        "start" => (await run.Start(runId.Value, ct)).Value?.GetType().Name,
        "start-parent" => (await parent.Start(runId.Value, ct)).Value?.GetType().Name,
        "provider-called" => await ProviderCalled(),
        "wait-signal" => (await run.WaitForStatusAsync(status => status.Step == 2, ct)).State.History.Length,
        "wait-child" => (await parent.WaitForStatusAsync(status => status.Step == 2, ct)).State.History.Length,
        "signal" => await run.Signal(new Approve("approved"), "approve-once", ct),
        "finish-child" => await child.Signal(new Approve("child-paid"), "child-approve-once", ct),
        "resume-child-outbox" => (await child.GetStatusAsync(ct)).State,
        "outcome" => (await run.WaitForStatusAsync(status => status.State == WorkflowRunState.Finished, ct)).State.Outcome,
        "parent-outcome" => (await parent.WaitForStatusAsync(status => status.State == WorkflowRunState.Finished, ct)).State.Outcome,
        "entity-replies" => (await entity.GetStateAsync(ct)).State.Count,
        "consumed-signals" => (await run.GetStatusAsync(ct)).ConsumedSignals.Count(),
        "child-answers" => (await parent.GetStatusAsync(ct)).History.Count(step => step.AnswerKind == WorkflowAnswerKind.Child),
        "root-outcomes" => await CountOutcomes(CrashWorkflow.Definition.Name, runId),
        "parent-outcomes" => await CountOutcomes(CrashParent.Definition.Name, runId),
        "child-outcomes" => await CountOutcomes(CrashChild.Definition.Name, child.Id),
        _ => throw new InvalidOperationException($"Unknown test command {command}."),
    };
    Console.WriteLine($"REPLY {reply}");
}
await host.StopAsync(ct);

async Task<string> ProviderCalled()
{
    await provider.Called.Task.WaitAsync(ct);
    return "called";
}

async Task<int> CountOutcomes(WorkflowTypeName type, WorkflowId id)
{
    var persistenceId = $"workflow/{Uri.EscapeDataString(type.Value)}/{Uri.EscapeDataString(id.Value)}";
    var outcomeCount = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
    system.ActorOf(Props.Create(() => new CountOutcomeRecords(persistenceId, outcomeCount)));
    return await outcomeCount.Task.WaitAsync(ct);
}

internal sealed class CountOutcomeRecords : ReceivePersistentActor
{
    public CountOutcomeRecords(string persistenceId, TaskCompletionSource<int> reply)
    {
        PersistenceId = persistenceId;
        var count = 0;
        Recover<RunFinished>(_ => count++);
        Recover<RecoveryCompleted>(_ =>
        {
            reply.TrySetResult(count);
            Context.Stop(Self);
        });
        RecoverAny(_ => { });
    }

    public override string PersistenceId { get; }
}

public sealed class CrashChildInboxGate : IWriteEventAdapter
{
    public static string Path { get; set; } = "";
    public string Manifest(object evt) => "";

    public object ToJournal(object evt)
    {
        File.WriteAllText(Path, "child outcome entered the parent's journal write");
        using var block = new ManualResetEventSlim();
        block.Wait(TimeSpan.FromMinutes(2));
        throw new InvalidOperationException("The test must kill the writer while the child outcome is in flight.");
    }
}
