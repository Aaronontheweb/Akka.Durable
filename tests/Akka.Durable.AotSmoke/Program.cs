using Akka.Durable;
using Microsoft.Extensions.DependencyInjection;
using CalculatorWork = Akka.Durable.Work<int, Command, Event>;

var command = new Calculate(3);
if (command.ToCommand() is not Calculate { Value: 3 })
    throw new InvalidOperationException("Command conversion failed.");

var context = new DecisionContext<int, Command, Event>(
    new EntityId("smoke"), new EntityTypeName("aot"), DateTimeOffset.UnixEpoch);

Decision<Command, Event> reply = context.Persist(new Added(3)).Reply(command, new Answer(3));
if (reply is not Handled<Command, Event> { Events.Length: 1, Effects: [ReplyEffect { Response: Reply { Value: Answer { Value: 3 } } }] })
    throw new InvalidOperationException("Typed reply construction failed.");

var work = CalculatorWork.Call((Calculator service) => service.CalculateAsync(command.Value, Durable.Token),
    Retry.Once, with: command, then: Continuations.Calculated, gaveUp: Continuations.GaveUp);
Decision<Command, Event> issued = context.Then(work);
if (issued is not Handled<Command, Event> { Effects: [WorkEffect { Work: CalculatorWork }] })
    throw new InvalidOperationException("Durable call construction failed.");

var target = new EntityDefinition<int, Command, Event>(new EntityTypeName("target"), _ => 0,
    (_, _, ctx) => ctx.Ignore(), (state, _) => state);
Decision<Command, Event> asked = context.Then(target.At(new EntityId("other")).Ask(new Calculate(1)));
if (asked is not Handled<Command, Event> { Effects: [WorkEffect] })
    throw new InvalidOperationException("Durable ask construction failed.");

var services = new ServiceCollection().AddSingleton<Calculator>();
using var provider = services.BuildServiceProvider();
var index = WorkMethodIndex.Build([typeof(Continuations)], [], new WorkServiceTypes(services));
var stored = (StoredCall)WorkRuntime.Store(work, context.UtcNow, null, index);
if (!stored.Method.IsPinned || stored.Method.DeclaringType is not null || stored.Method.Assembly is not null)
    throw new InvalidOperationException("A pinned operation retained a declaring type.");
var result = await WorkRuntime.Call(stored, index, provider, new WorkDelivery("smoke", 1), CancellationToken.None);
var method = WorkRuntime.Continuation(stored.Options.Then, index)!;
if (WorkRuntime.Continue(method, 0, command, context, hasAnswer: true, result) is not
    Handled<Command, Event> { Events: [{ Value: Added { Value: 3 } }] })
    throw new InvalidOperationException("Pinned dispatch or continuation lookup failed.");

Console.WriteLine("Native AOT smoke passed: typed work, pinned dispatch and continuation lookup.");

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
    [DurableContinuation("smoke.calculated")]
    public static Decision<Command, Event> Calculated(int state, int result, Calculate request,
        DecisionContext<int, Command, Event> context) => context.Persist(new Added(result));
    public static Decision<Command, Event> GaveUp(int state, Calculate request,
        DecisionContext<int, Command, Event> context) => context.Ignore();
}

public sealed class Calculator
{
    [DurableOperation("smoke.calculate")]
    public Task<int> CalculateAsync(int value, CancellationToken ct) => Task.FromResult(value);
}
