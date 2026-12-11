// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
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

var provider = new CrashProvider(args[1], args[2] is "block-provider" or "before-race-answer", args[2] == "block-final-retry");
CrashChildInboxGate.Path = args[1] + ".child-delivery";
CrashRaceAnswerGate.Path = args[1] + ".race-answer";
using var host = new HostBuilder().ConfigureServices(services =>
{
    services.AddDurableEntities();
    services.AddSingleton<ICrashProvider>(provider);
    services.AddAkka("workflow-crash-host", builder => builder
        .WithSqlPersistence(connectionString: $"Data Source={args[0]}", providerName: ProviderName.SQLiteMS,
            journalBuilder: journal =>
            {
                if (args[2] == "block-child") journal.AddWriteEventAdapter<CrashChildInboxGate>("block-child-inbox", [typeof(RunChildFinished)]);
                if (args[2] == "before-race-answer")
                    journal.AddWriteEventAdapter<CrashRaceAnswerGate>("block-race-answer", [typeof(StoredWorkflowStep)]);
            })
        .WithLocalReminders(reminders => reminders.WithResolver(system => new DurableEntityReminderResolver(system)))
        .WithCustomSerializer(CrashSerializer.CreateSerializerDetails)
        .WithDurableEntity(CrashEntity.Definition)
        .WithDurableWorkflow(CrashWorkflow.Definition)
        .WithDurableWorkflow(CrashParent.Definition)
        .WithDurableWorkflow(CrashChild.Definition)
        .WithDurableWorkflow(CrashBoundedCall.Definition)
        .WithDurableWorkflow(CrashCallRace.Definition)
        .WithDurableWorkflow(CrashDeadline.Definition));
}).Build();
using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
var ct = timeout.Token;
await host.StartAsync(ct);
var system = host.Services.GetRequiredService<ActorSystem>();
var runId = new WorkflowId("order");
var run = CrashWorkflow.Definition.Ref(system, runId);
var parent = CrashParent.Definition.Ref(system, runId);
var bounded = CrashBoundedCall.Definition.Ref(system, runId);
var deadline = CrashDeadline.Definition.Ref(system, runId);
var race = CrashCallRace.Definition.Ref(system, runId);
var child = CrashChild.Definition.Ref(system, new WorkflowId(ChildAddress.IdFor(CrashParent.Definition.Name.Value, runId.Value, 1)));
var entity = host.Services.GetRequiredService<IDurableEntityRefs<CrashCommand, ReplyCount, Replied>>().Get(new EntityId(runId.Value));

Console.WriteLine("READY");
while (await Console.In.ReadLineAsync(ct) is { } command)
{
    object? reply = command switch
    {
        "start" => (await run.Start(runId.Value, ct)).Value?.GetType().Name,
        "start-race" => (await race.Start(runId.Value, ct)).Value?.GetType().Name,
        "stop-race" => await race.Signal(new Approve("stop"), "stop-once", ct),
        "finish-race" => await race.Signal(new Approve("reviewed"), "reviewed-once", ct),
        "race-step" => (await race.GetStatusAsync(ct)).History.Single().AnswerKind,
        "race-outcome" => await race.WaitForOutcome(ct),
        "race-outcomes" => await CountOutcomes(CrashCallRace.Definition.Name, runId),
        "start-bounded" => (await bounded.Start(runId.Value, ct)).Value?.GetType().Name,
        "final-attempt-called" => await Called(provider.FinalAttemptCalled),
        "bounded-outcome" => await bounded.WaitForOutcome(ct),
        "bounded-history" => (await bounded.GetStatusAsync(ct)).History.Single().AnswerKind,
        "bounded-outcomes" => await CountOutcomes(CrashBoundedCall.Definition.Name, runId),
        "start-deadline" => await StartDeadline(),
        "deadline-outcome" => await deadline.WaitForOutcome(ct),
        "deadline-history" => (await deadline.GetStatusAsync(ct)).History.Single().AnswerKind,
        "deadline-outcomes" => await CountOutcomes(CrashDeadline.Definition.Name, runId),
        "start-parent" => (await parent.Start(runId.Value, ct)).Value?.GetType().Name,
        "provider-called" => await Called(provider.Called),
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

async Task<string> Called(TaskCompletionSource call)
{
    await call.Task.WaitAsync(ct);
    return "called";
}

async Task<long> StartDeadline()
{
    var due = DateTimeOffset.UtcNow.AddSeconds(5);
    await deadline.Start(due, ct);
    return due.UtcTicks;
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

public sealed class CrashRaceAnswerGate : IWriteEventAdapter
{
    public static string Path { get; set; } = "";
    public string Manifest(object evt) => "";

    public object ToJournal(object evt)
    {
        if (evt is not StoredWorkflowStep { Key.Kind: "WaitCall", AnswerKind: WorkflowAnswerKind.Signal }) return evt;
        File.WriteAllText(Path, "signal held, race answer entering the journal");
        using var block = new ManualResetEventSlim();
        block.Wait(TimeSpan.FromMinutes(2));
        throw new InvalidOperationException("The test must kill the writer before its race answer is committed.");
    }
}
