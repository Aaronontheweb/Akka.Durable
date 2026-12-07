using Akka.Durable;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using CalculatorWork = Akka.Durable.Work<int, Command, Event>;

var command = new Calculate(3);
if (command.ToCommand() is not Calculate { Value: 3 })
    throw new InvalidOperationException("Command conversion failed.");

var context = new DecisionContext<int, Command, Event>(
    new EntityId("smoke"), new EntityTypeName("aot"), DateTimeOffset.UnixEpoch);

Decision<Command, Event> reply = context.Persist(new Added(3)).Reply(command, new Answer(3));
if (reply is not Handled<Command, Event> { Events.Length: 1, Effects: [ReplyEffect { Response: Reply { Value: Answer { Value: 3 } } }] })
    throw new InvalidOperationException("Typed reply construction failed.");

var work = CalculatorWork.Call((Calculator service) => service.CalculateAsync(command.Value, SmokeMode.Calculate, Durable.Token),
    Retry.Once, with: command, then: Continuations.Calculated, gaveUp: Continuations.GaveUp);
Decision<Command, Event> issued = context.Then(work);
if (issued is not Handled<Command, Event> { Effects: [WorkEffect { Work: CalculatorWork }] })
    throw new InvalidOperationException("Durable call construction failed.");

var target = new EntityDefinition<int, Command, Event>(new EntityTypeName("target"), _ => 0,
    (_, _, ctx) => ctx.Ignore(), (state, _) => state);
Decision<Command, Event> asked = context.Then(target.At(new EntityId("other")).Ask(new Calculate(1)));
if (asked is not Handled<Command, Event> { Effects: [WorkEffect] })
    throw new InvalidOperationException("Durable ask construction failed.");

var services = new ServiceCollection().AddLogging().AddSingleton<Calculator>().AddDurableEntityRecoveryHealthCheck();
using var provider = services.BuildServiceProvider();
var health = await provider.GetRequiredService<HealthCheckService>().CheckHealthAsync();
if (health.Entries["akka-durable-entity-recovery"].Status != HealthStatus.Healthy)
    throw new InvalidOperationException("The recovery health check failed with no entities in backoff.");
var index = WorkMethodIndex.Build([typeof(Continuations)], [], new WorkServiceTypes(services));
var stored = (StoredCall)WorkRuntime.Store(work, context.UtcNow, null, index);
if (!stored.Method.IsPinned || stored.Method.DeclaringType is not null || stored.Method.Assembly is not null)
    throw new InvalidOperationException("A pinned operation retained a declaring type.");
if (stored.BusinessArguments is not [3, SmokeMode.Calculate]
    || stored.Arguments.Length != 3)
    throw new InvalidOperationException("The business view of the stored call lost a value.");
if (WorkValues.Decode(WorkValues.Encode(SmokeMode.Calculate)) is not SmokeMode.Calculate)
    throw new InvalidOperationException("The framework enum codec lost a value.");
var result = await WorkRuntime.Call(stored, index, provider, new WorkDelivery("smoke", 1), CancellationToken.None);
var method = WorkRuntime.Continuation(stored.Options.Then, index)!;
if (WorkRuntime.Continue(method, 0, command, context, hasAnswer: true, result) is not
    Handled<Command, Event> { Events: [{ Value: Added { Value: 3 } }] })
    throw new InvalidOperationException("Pinned dispatch or continuation lookup failed.");

var workflow = SmokeWorkflow.Definition.Activate(provider);
var workflowId = new WorkflowId("smoke");
var journal = new SmokeJournal();
var firstReplay = new WorkflowReplay(journal);
if (workflow.Replay(3, new WorkflowContext<SmokeSignal>(workflowId, SmokeWorkflow.Definition.Name, "smoke", firstReplay), out _)
    || firstReplay.Pending is not { Request: WorkflowCallRequest call } pending)
    throw new InvalidOperationException("The workflow did not suspend at its durable call.");
if (pending.Key.Target is not null || pending.Key.Operation?.StartsWith("smoke.calculate ", StringComparison.Ordinal) != true)
    throw new InvalidOperationException("The workflow step key did not use its durable name.");
var answer = await WorkRuntime.Call(call.Stored, call.Call.Method, call.Call.ServiceType, provider,
    new WorkDelivery("smoke/1", 1), CancellationToken.None);
journal.Add(new StoredWorkflowStep(pending.Step, pending.Key, WorkflowAnswerKind.Value).WithAnswer(answer));
var secondReplay = new WorkflowReplay(journal);
if (!workflow.Replay(3, new WorkflowContext<SmokeSignal>(workflowId, SmokeWorkflow.Definition.Name, "smoke", secondReplay), out var outcome)
    || outcome != 6)
    throw new InvalidOperationException("The workflow did not replay its committed answer.");

var raced = SmokeRacedWorkflow.Definition.Activate(provider);
var racedReplay = new WorkflowReplay(journal);
if (!raced.Replay(3, new WorkflowContext<SmokeSignal>(workflowId, SmokeRacedWorkflow.Definition.Name, "smoke", racedReplay), out var racedOutcome)
    || racedOutcome != 6)
    throw new InvalidOperationException("The raced workflow did not replay the plain call answer.");
var signaled = new SmokeJournal();
signaled.Add(new StoredWorkflowStep(2, new WorkflowStepKey("WaitCall", "1"), WorkflowAnswerKind.Signal)
    .WithAnswer((SmokeSignal)new SmokeCancel()));
var stoppingReplay = new WorkflowReplay(signaled);
if (raced.Replay(3, new WorkflowContext<SmokeSignal>(workflowId, SmokeRacedWorkflow.Definition.Name, "smoke", stoppingReplay), out _)
    || stoppingReplay.Pending is not { Step: 1, Request: WorkflowCallStop })
    throw new InvalidOperationException("The handle did not replay the signal and suspend at Stop.");
signaled.Stop = new RunStepChange(1, RunStepChange.StopCall, pending.Key);
var stoppedReplay = new WorkflowReplay(signaled);
if (!raced.Replay(3, new WorkflowContext<SmokeSignal>(workflowId, SmokeRacedWorkflow.Definition.Name, "smoke", stoppedReplay), out var stoppedOutcome)
    || stoppedOutcome != -1)
    throw new InvalidOperationException("The handle did not replay the stopped call.");

Console.WriteLine("Native AOT smoke passed: typed work, enum arguments, pinned dispatch, continuation lookup, plain call and call handle replay, and recovery health.");

public sealed record Calculate(int Value) : IReplies<Command, Reply>
{
    public Command ToCommand() => new(this);
}
public readonly union Command(Calculate);
public sealed record Added(int Value);
public readonly union Event(Added);
public sealed record Answer(int Value);
public sealed record Rejected(string Reason);
public readonly union Reply(Answer, Rejected);
public static class Continuations
{
    [Durable("smoke.calculated")]
    public static Decision<Command, Event> Calculated(int state, int result, Calculate request,
        DecisionContext<int, Command, Event> context) => context.Persist(new Added(result));
    public static Decision<Command, Event> GaveUp(int state, Calculate request,
        DecisionContext<int, Command, Event> context) => context.Ignore();
}

public enum SmokeMode { Calculate = -3 }

public sealed class Calculator
{
    [Durable("smoke.calculate")]
    public Task<int> CalculateAsync(int value, SmokeMode mode, CancellationToken ct) =>
        Task.FromResult(mode == SmokeMode.Calculate ? value : -1);
}

public sealed record SmokeCancel;
public readonly union SmokeSignal(SmokeCancel);

public sealed class SmokeWorkflow(Calculator calculator) : Workflow<int, SmokeSignal, int>
{
    public static readonly WorkflowType<int, SmokeSignal, int> Definition = Define<SmokeWorkflow>();

    protected override async Durable<int> Run(int input, WorkflowContext<SmokeSignal> ctx) =>
        input + await ctx.Call(() => calculator.CalculateAsync(input, SmokeMode.Calculate, Durable.Token));
}

public sealed class SmokeRacedWorkflow(Calculator calculator) : Workflow<int, SmokeSignal, int>
{
    public static readonly WorkflowType<int, SmokeSignal, int> Definition = Define<SmokeRacedWorkflow>();

    protected override async Durable<int> Run(int input, WorkflowContext<SmokeSignal> ctx)
    {
        var h = ctx.Start(() => calculator.CalculateAsync(input, SmokeMode.Calculate, Durable.Token));
        var waited = await ctx.Wait(h);
        if (waited is WorkflowSignal<SmokeSignal> or WorkflowDeadline)
            await h.Stop();
        return waited switch
        {
            WorkflowCallAnswered<int> answer => input + answer.Answer,
            WorkflowSignal<SmokeSignal> stopped => stopped.Signal switch { SmokeCancel => -1 },
            WorkflowDeadline => -2,
        };
    }
}

internal sealed class SmokeJournal : IWorkflowJournal
{
    private readonly SortedDictionary<int, StoredWorkflowStep> _steps = [];
    internal RunStepChange? Stop { get; set; }

    public StoredWorkflowStep? Read(int step) => _steps.GetValueOrDefault(step);
    public RunStepChange? ReadStop(int step) => Stop?.Step == step ? Stop : null;
    public (int Step, WorkflowStepKey Key)? NextRecordedAfter(int step) =>
        _steps.Values.FirstOrDefault(answer => answer.Step > step) is { } next ? (next.Step, next.Key) : null;

    internal void Add(StoredWorkflowStep step) => _steps.Add(step.Step, step);
}
