// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using Akka.Actor;
using Akka.Serialization;
using Akka.Serialization.V2;

namespace Akka.Durable.CrashHost;

public interface ICrashProtocol;

[AkkaSerializer<ICrashProtocol>("durable-crash-test", 22942)]
public sealed partial class CrashSerializer : AkkaSerializer
{
    public static partial SerializerDetails CreateSerializerDetails(ExtendedActorSystem system);
}

[AkkaSerializable(Manifest = "crash-test-approve-v1")]
public sealed record Approve([property: AkkaField(0)] string Value) : ICrashProtocol;

[AkkaSerializable(Manifest = "crash-test-signal-v1")]
public readonly union CrashSignal(Approve) : ICrashProtocol;

[AkkaSerializable(Manifest = "crash-test-command-v1")]
public readonly union CrashCommand(Confirm) : ICrashProtocol;

[AkkaSerializable(Manifest = "crash-test-confirm-v1")]
public sealed record Confirm([property: AkkaField(0)] string Value) : IReplies<CrashCommand, Confirmed>, ICrashProtocol;

[AkkaSerializable(Manifest = "crash-test-confirmed-v1")]
public sealed record Confirmed([property: AkkaField(0)] string Value) : ICrashProtocol;

[AkkaSerializable(Manifest = "crash-test-event-v1")]
public sealed record Replied([property: AkkaField(0)] string Value) : ICrashProtocol;

[AkkaSerializable(Manifest = "crash-test-entity-state-v1")]
public sealed record ReplyCount([property: AkkaField(0)] int Count) : ICrashProtocol;

public static class CrashEntity
{
    public static readonly EntityDefinition<ReplyCount, CrashCommand, Replied> Definition = new(
        new EntityTypeName("crash-entity"), _ => new(0),
        (_, command, ctx) => command switch
        {
            Confirm confirm => ctx.Persist(new Replied(confirm.Value)).Reply(confirm, new Confirmed(confirm.Value)),
        },
        (state, _) => new(state.Count + 1));
}

public interface ICrashProvider
{
    Task<string> Charge(WorkDelivery delivery, CancellationToken cancellationToken);
}

public sealed class CrashProvider(string file, bool block, bool blockFinalRetry = false) : ICrashProvider
{
    private readonly TaskCompletionSource<string> _answer = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource Called { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource FinalAttemptCalled { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public async Task<string> Charge(WorkDelivery delivery, CancellationToken cancellationToken)
    {
        await File.AppendAllTextAsync(file, delivery.Id + Environment.NewLine, cancellationToken);
        Called.TrySetResult();
        if (blockFinalRetry)
        {
            if (delivery.Attempt == 1) throw new InvalidOperationException("provider unavailable");
            FinalAttemptCalled.TrySetResult();
        }
        return block || blockFinalRetry ? await _answer.Task.WaitAsync(cancellationToken) : "paid";
    }
}

public sealed class CrashWorkflow(ICrashProvider provider) : Workflow<string, CrashSignal, string>
{
    public static readonly WorkflowType<string, CrashSignal, string> Definition = Define<CrashWorkflow>("crash-workflow");

    protected override async Durable<string> Run(string input, WorkflowContext<CrashSignal> ctx)
    {
        var charge = await ctx.Call(() => provider.Charge(Durable.Delivery, Durable.Token));
        var approval = (await ctx.Wait()) switch { Approve signal => signal.Value };
        var reply = await ctx.Entity(CrashEntity.Definition.At(new EntityId(input))).Ask(new Confirm(approval));
        return $"{charge}/{reply.Value}";
    }
}

public sealed class CrashChild : Workflow<string, CrashSignal, string>
{
    public static readonly WorkflowType<string, CrashSignal, string> Definition = Define<CrashChild>("crash-child");

    protected override async Durable<string> Run(string input, WorkflowContext<CrashSignal> ctx) =>
        (await ctx.Wait()) switch { Approve signal => signal.Value };
}

public sealed class CrashParent : Workflow<string, CrashSignal, string>
{
    public static readonly WorkflowType<string, CrashSignal, string> Definition = Define<CrashParent>("crash-parent");

    protected override async Durable<string> Run(string input, WorkflowContext<CrashSignal> ctx)
    {
        var child = ctx.Start(CrashChild.Definition, input);
        var outcome = await child;
        var reply = await ctx.Entity(CrashEntity.Definition.At(new EntityId(input))).Ask(new Confirm(outcome));
        return reply.Value;
    }
}


public sealed class CrashBoundedCall(ICrashProvider provider) : Workflow<string, CrashSignal, string>
{
    public static readonly WorkflowType<string, CrashSignal, string> Definition = Define<CrashBoundedCall>("crash-bounded");

    protected override async Durable<string> Run(string input, WorkflowContext<CrashSignal> ctx) =>
        await ctx.Call(() => provider.Charge(Durable.Delivery, Durable.Token),
            Retry.Every(TimeSpan.FromSeconds(1), 2),
            gaveUp: failure => $"{failure.Reason}/{failure.Attempts}/{failure.Error}");
}

public sealed class CrashDeadline : Workflow<DateTimeOffset, CrashSignal, string>
{
    public static readonly WorkflowType<DateTimeOffset, CrashSignal, string> Definition = Define<CrashDeadline>("crash-deadline");

    protected override async Durable<string> Run(DateTimeOffset input, WorkflowContext<CrashSignal> ctx) =>
        (await ctx.Wait(until: input)) switch
        {
            WorkflowDeadline deadline => deadline.At.UtcTicks.ToString(System.Globalization.CultureInfo.InvariantCulture),
            WorkflowSignal<CrashSignal> => "signaled",
        };
}

public sealed class CrashCallRace(ICrashProvider provider) : Workflow<string, CrashSignal, string>
{
    public static readonly WorkflowType<string, CrashSignal, string> Definition = Define<CrashCallRace>("crash-race");

    protected override async Durable<string> Run(string input, WorkflowContext<CrashSignal> ctx)
    {
        var h = ctx.Start(() => provider.Charge(Durable.Delivery, Durable.Token));
        var waited = await ctx.Wait(h);
        if (waited is WorkflowSignal<CrashSignal> or WorkflowDeadline)
            await h.Stop();
        var result = waited switch
        {
            WorkflowCallAnswered<string> answer => answer.Answer,
            WorkflowSignal<CrashSignal> stopped => stopped.Signal switch { Approve stop => stop.Value },
            WorkflowDeadline => "deadline",
        };
        return (await ctx.Wait()) switch { Approve next => $"{result}/{next.Value}" };
    }
}
