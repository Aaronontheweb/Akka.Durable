using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using Akka.Hosting;
using Akka.Serialization.V2;

namespace Akka.Durable;

/// <summary>A workflow checkpoint, the completed awaits in its current phase, and its queued signals.</summary>
[AkkaSerializable(Manifest = "durable-await-state-v1")]
public sealed record AwaitWorkflowState(
    [property: AkkaField(0)] object Checkpoint,
    [property: AkkaField(1)] ImmutableArray<AwaitWorkflowFact> Completed,
    [property: AkkaField(2)] ImmutableArray<AwaitWorkflowFact> Inbox,
    [property: AkkaField(3)] object? ProposedOutcome = null)
    : IDurableEntityProtocol
{
    /// <summary>The number of awaits completed since the workflow last entered a checkpoint.</summary>
    public int CompletedCount => Completed.Length;
    /// <summary>The number of signals waiting for a receive or a terminal decision.</summary>
    public int QueuedSignalCount => Inbox.Length;
}

/// <summary>The journal envelope for an await result or an outside signal.</summary>
[AkkaSerializable(Manifest = "durable-await-fact-v1")]
public sealed record AwaitWorkflowFact : IDurableEntityProtocol
{
    internal const int Signal = 0, Replied = 1, Unanswered = 2, Continue = 3, TimeReached = 4, ReceiveElapsed = 5;

    internal AwaitWorkflowFact(int kind, object? value = null, int reason = 0, string? error = null, DateTimeOffset? observedAt = null) =>
        (Kind, Value, Reason, Error, ObservedAt) = (kind, value, reason, error, observedAt);

    [AkkaField(0)] internal int Kind { get; init; }
    [AkkaField(1)] internal object? Value { get; init; }
    [AkkaField(2)] internal int Reason { get; init; }
    [AkkaField(3)] internal string? Error { get; init; }
    [AkkaField(4)] internal DateTimeOffset? ObservedAt { get; init; }
}

// Journal the discriminant and domain payload, rather than serializing the public generic result union.
internal enum AwaitChildReplyKind { Started, AlreadyRunning, AlreadyFinished, NotStarted, Running, Finished }

[AkkaSerializable(Manifest = "durable-await-child-reply-v1")]
internal sealed record AwaitChildReply(
    [property: AkkaField(0)] AwaitChildReplyKind Kind,
    [property: AkkaField(1)] object? Value = null,
    [property: AkkaField(2)] DateTimeOffset? At = null) : IDurableEntityProtocol;

/// <summary>A reply to an awaited entity or child workflow call.</summary>
public sealed record WorkflowReplied<TReply>(TReply Reply);

/// <summary>The caller did not receive a reply. The target may have applied the request.</summary>
/// <param name="Reason">Why no reply arrived.</param>
/// <param name="Error">An error message when there was one.</param>
/// <param name="ObservedAt">When the workflow accepted the unanswered result.</param>
public sealed record WorkflowUnanswered(GaveUpReason Reason, string? Error, DateTimeOffset ObservedAt);

/// <summary>The result of an awaited entity or child workflow call.</summary>
public readonly union WorkflowAskResult<TReply>(WorkflowReplied<TReply>, WorkflowUnanswered);

/// <summary>The oldest queued signal reached the timed receive.</summary>
public sealed record WorkflowSignalReceived<TSignal>(TSignal Signal);

/// <summary>The timed receive's deadline was reached.</summary>
public sealed record WorkflowReceiveElapsed;

/// <summary>The result of waiting for a signal until a deadline.</summary>
public readonly union WorkflowReceiveResult<TSignal>(WorkflowSignalReceived<TSignal>, WorkflowReceiveElapsed);

/// <summary>
/// Describes a workflow as short async phases. Each phase runs from a typed checkpoint and can await typed
/// signals and entity replies. It ends by returning the next checkpoint or the workflow's outcome.
/// </summary>
/// <remarks>
/// A phase can be evaluated again. Write pure code between awaits and keep application I/O in durable entities.
/// Only the current phase's completed awaits are kept in its running state. Keep the meaning and order of its
/// awaits compatible with checkpoints that are already running.
/// </remarks>
public sealed class AwaitWorkflow<TInput, TState, TSignal, TOutcome>
    where TInput : notnull
    where TState : notnull
    where TSignal : notnull
    where TOutcome : notnull
{
    private readonly Func<TState, WorkflowAwaitContext<TInput, TState, TSignal, TOutcome>,
        Task<Transition<TState, TOutcome>>> _run;
    private readonly Func<TState, TOutcome, TSignal, Transition<TState, TOutcome>> _onSignal;
    private readonly Func<TInput, TState> _start;

    /// <summary>Defines an await workflow with a typed checkpoint, signal protocol, and terminal signal policy.</summary>
    /// <param name="typeName">The durable workflow type's name.</param>
    /// <param name="start">Returns the first checkpoint from the workflow's input.</param>
    /// <param name="run">Runs the current phase until a durable await, a checkpoint, or a finish.</param>
    /// <param name="cancel">Turns a cancel request into a signal.</param>
    /// <param name="onSignal">
    /// Decides a queued signal at a proposed finish. Stay keeps the proposed outcome, Finish replaces it,
    /// and Next continues at another checkpoint. Signals are decided in arrival order.
    /// </param>
    /// <param name="options">The settings of the entity that hosts the workflow.</param>
    public AwaitWorkflow(
        WorkflowTypeName typeName,
        Func<TInput, TState> start,
        Func<TState, WorkflowAwaitContext<TInput, TState, TSignal, TOutcome>, Task<Transition<TState, TOutcome>>> run,
        Func<CancelRequest, TSignal> cancel,
        Func<TState, TOutcome, TSignal, Transition<TState, TOutcome>> onSignal,
        EntityOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(start);
        ArgumentNullException.ThrowIfNull(run);
        ArgumentNullException.ThrowIfNull(cancel);
        ArgumentNullException.ThrowIfNull(onSignal);
        _run = run;
        _onSignal = onSignal;
        _start = start;
        Definition = new(typeName, Start, Work, Decide, request => Signal(cancel(request)),
            failure => new AwaitWorkflowFact(AwaitWorkflowFact.Unanswered, reason: (int)failure.Reason, error: failure.Error),
            options);
    }

    /// <summary>The underlying definition for entity calls and existing workflow tooling.</summary>
    public WorkflowDefinition<TInput, AwaitWorkflowState, AwaitWorkflowFact, TOutcome> Definition { get; }

    /// <summary>Turns a signal from this workflow's protocol into an entity-to-workflow notification.</summary>
    public AwaitWorkflowFact Signal(TSignal signal) =>
        signal is null or IUnion { Value: null }
            ? throw new ArgumentException("A workflow signal must have a value.", nameof(signal))
            : new AwaitWorkflowFact(AwaitWorkflowFact.Signal, signal);

    /// <summary>Reads the domain checkpoint from a running workflow's state.</summary>
    public TState Checkpoint(AwaitWorkflowState state) => ReadState(state);

    private AwaitWorkflowState Start(TInput input) => NewCheckpoint(_start(input), []);

    private static AwaitWorkflowState NewCheckpoint(TState checkpoint, ImmutableArray<AwaitWorkflowFact> inbox)
    {
        ArgumentNullException.ThrowIfNull(checkpoint);
        return new AwaitWorkflowState(checkpoint, [], inbox);
    }

    private TState ReadState(AwaitWorkflowState state) =>
        state.Checkpoint is TState checkpoint ? checkpoint : throw new InvalidOperationException(
            $"Workflow [{Definition.TypeName.Value}] holds a checkpoint outside {typeof(TState).FullName}.");

    private WorkList<AwaitWorkflowFact> Work(AwaitWorkflowState state, WorkContext<TInput, AwaitWorkflowFact> ctx)
    {
        if (state.ProposedOutcome is not null) return Continue(ctx);

        var (phase, transition) = Project(state, ctx.Id, ctx.Input, ctx);
        return transition is not null || (phase.AcceptsSignal && !state.Inbox.IsEmpty)
            ? Continue(ctx)
            : phase.Work;
    }

    private static TimerWork<AwaitWorkflowFact> Continue(WorkContext<TInput, AwaitWorkflowFact> ctx) =>
        ctx.Timer(ctx.EnteredAt, new AwaitWorkflowFact(AwaitWorkflowFact.Continue));

    private Transition<AwaitWorkflowState, TOutcome> Decide(AwaitWorkflowState state, AwaitWorkflowFact fact,
        DecideContext<TInput, AwaitWorkflowState, TOutcome> ctx) =>
        fact.Kind switch
        {
            AwaitWorkflowFact.Signal when fact.Value is TSignal signal && signal is not IUnion { Value: null } =>
                Advance(state with { Inbox = state.Inbox.Add(fact) }, ctx),
            AwaitWorkflowFact.Replied or AwaitWorkflowFact.Unanswered =>
                AcceptResult(state, fact, WorkflowAwaitOperation.Ask, ctx),
            AwaitWorkflowFact.TimeReached =>
                AcceptResult(state, fact, WorkflowAwaitOperation.Delay, ctx),
            AwaitWorkflowFact.ReceiveElapsed =>
                AcceptResult(state, fact, WorkflowAwaitOperation.ReceiveUntil, ctx),
            AwaitWorkflowFact.Continue => Advance(state, ctx, mayFinish: true),
            _ => throw UnexpectedResult(),
        };

    private Transition<AwaitWorkflowState, TOutcome> AcceptResult(AwaitWorkflowState state, AwaitWorkflowFact fact,
        WorkflowAwaitOperation expected, DecideContext<TInput, AwaitWorkflowState, TOutcome> ctx)
    {
        if (state.ProposedOutcome is not null || Project(state, ctx.Id, ctx.Input).Context.Pending != expected)
            throw UnexpectedResult();

        if (fact.Kind == AwaitWorkflowFact.Unanswered) fact = fact with { ObservedAt = ctx.Now };
        return Advance(state with { Completed = state.Completed.Add(fact) }, ctx);
    }

    private Transition<AwaitWorkflowState, TOutcome> Advance(AwaitWorkflowState state,
        DecideContext<TInput, AwaitWorkflowState, TOutcome> ctx, bool mayFinish = false)
    {
        while (true)
        {
            if (state.ProposedOutcome is TOutcome outcome) return Settle(state, outcome, ctx, mayFinish);

            var (phase, next) = Project(state, ctx.Id, ctx.Input);
            switch (next?.Value)
            {
                case NextTransition<TState> move:
                    return ctx.Next(NewCheckpoint(move.State, state.Inbox));
                case FinishTransition<TOutcome> finish:
                    return Settle(state, finish.Outcome, ctx, mayFinish);
            }

            if (!phase.AcceptsSignal || state.Inbox.IsEmpty)
                return ctx.Next(state);

            state = state with { Completed = state.Completed.Add(state.Inbox[0]), Inbox = state.Inbox.RemoveAt(0) };
        }
    }

    private Transition<AwaitWorkflowState, TOutcome> Settle(AwaitWorkflowState state, TOutcome outcome,
        DecideContext<TInput, AwaitWorkflowState, TOutcome> ctx, bool mayFinish)
    {
        ArgumentNullException.ThrowIfNull(outcome);
        var inbox = state.Inbox;
        while (!inbox.IsEmpty)
        {
            var signal = (TSignal)inbox[0].Value!;
            inbox = inbox.RemoveAt(0);
            switch (_onSignal(ReadState(state), outcome, signal).Value)
            {
                case NextTransition<TState> move:
                    return ctx.Next(NewCheckpoint(move.State, inbox));
                case FinishTransition<TOutcome> replacement:
                    outcome = replacement.Outcome;
                    ArgumentNullException.ThrowIfNull(outcome);
                    break;
                case StayTransition:
                    break;
                default:
                    throw new InvalidOperationException("An await workflow's onSignal must return Next, Finish or Stay.");
            }
        }

        // Let the engine offer the remaining held facts to this staged outcome before it takes effect.
        return mayFinish ? ctx.Finish(outcome) : ctx.Next(state with { ProposedOutcome = outcome, Inbox = [] });
    }

    private InvalidOperationException UnexpectedResult() => new(
        $"Workflow [{Definition.TypeName.Value}] received a result that does not match its current await.");

    private (WorkflowAwaitContext<TInput, TState, TSignal, TOutcome> Context, Transition<TState, TOutcome>? Transition)
        Project(AwaitWorkflowState state, WorkflowId id, TInput input, WorkContext<TInput, AwaitWorkflowFact>? work = null)
    {
        var phase = new WorkflowAwaitContext<TInput, TState, TSignal, TOutcome>(id, input, state.Completed, work);
        var task = _run(ReadState(state), phase);
        if (task.IsCompleted)
        {
            var transition = task.GetAwaiter().GetResult();
            if (!phase.Consumed || phase.Pending is not null)
                throw new InvalidOperationException("An await phase returned without consuming its recorded results or awaiting its operation.");
            if (transition.Value is not (NextTransition<TState> or FinishTransition<TOutcome>))
                throw new InvalidOperationException("An await phase must return Next or Finish.");
            return (phase, transition);
        }

        if (!phase.Consumed || !phase.Suspended)
            throw new InvalidOperationException("Await each workflow operation in sequence. An await phase cannot wait on ordinary asynchronous work.");
        return (phase, null);
    }
}

internal enum WorkflowAwaitOperation { Receive, Ask, Delay, ReceiveUntil }

/// <summary>Operations available within a durable await phase.</summary>
public sealed class WorkflowAwaitContext<TInput, TState, TSignal, TOutcome>
    where TInput : notnull
    where TState : notnull
    where TSignal : notnull
    where TOutcome : notnull
{
    private readonly ImmutableArray<AwaitWorkflowFact> _completed;
    private readonly WorkContext<TInput, AwaitWorkflowFact>? _work;
    private int _position;

    internal WorkflowAwaitContext(WorkflowId id, TInput input, ImmutableArray<AwaitWorkflowFact> completed,
        WorkContext<TInput, AwaitWorkflowFact>? work) => (Id, Input, _completed, _work) = (id, input, completed, work);

    public WorkflowId Id { get; }
    public TInput Input { get; }
    internal WorkflowAwaitOperation? Pending { get; private set; }
    internal bool AcceptsSignal => Pending is WorkflowAwaitOperation.Receive or WorkflowAwaitOperation.ReceiveUntil;
    internal WorkList<AwaitWorkflowFact> Work { get; private set; } = WorkList<AwaitWorkflowFact>.Nothing;
    internal bool Consumed => _position == _completed.Length;
    internal bool Suspended { get; private set; }

    /// <summary>Waits for the next signal in this workflow's protocol.</summary>
    public WorkflowAwait<TSignal> Receive() => Read(WorkflowAwaitOperation.Receive, fact =>
        fact.Kind == AwaitWorkflowFact.Signal && fact.Value is TSignal signal
            ? signal
            : throw WrongResult());

    /// <summary>
    /// Waits for the oldest queued signal or an absolute deadline. The workflow's reminder supplies the deadline.
    /// Derive the date from recorded information so recovery uses the same deadline.
    /// </summary>
    public WorkflowAwait<WorkflowReceiveResult<TSignal>> ReceiveUntil(DateTimeOffset at)
    {
        var result = Read<WorkflowReceiveResult<TSignal>>(WorkflowAwaitOperation.ReceiveUntil, fact => fact.Kind switch
        {
            AwaitWorkflowFact.Signal when fact.Value is TSignal signal => new WorkflowSignalReceived<TSignal>(signal),
            AwaitWorkflowFact.ReceiveElapsed => new WorkflowReceiveElapsed(),
            _ => throw WrongResult(),
        });

        if (!result.IsCompleted && _work is { } work)
            Work = work.Timer(at, new AwaitWorkflowFact(AwaitWorkflowFact.ReceiveElapsed));
        return result;
    }

    /// <summary>
    /// Sends a typed command once. A timeout, failure or interrupted delivery gives an unanswered result.
    /// Decide after inspecting it whether to ask again, reconcile, or keep waiting for a signal.
    /// </summary>
    public WorkflowAwait<WorkflowAskResult<TReply>> Ask<TCommand, TReply>(
        EntityId target, IReplies<TCommand, TReply> command)
        where TReply : notnull
    {
        ArgumentNullException.ThrowIfNull(command);
        var result = ReadReply(value => value is TReply reply ? reply : throw WrongResult());

        if (!result.IsCompleted && _work is { } work)
            Work = work.Send(target, command, reply => Reply(reply));

        return result;
    }

    /// <summary>
    /// Starts a child and waits for its typed start reply. If the reply is unanswered, retry with the same
    /// durable id and input. An existing child keeps its original input.
    /// </summary>
    public WorkflowAwait<WorkflowAskResult<StartResult<TChildOutcome>>> StartChild<TChildInput, TChildState, TChildFact, TChildOutcome>(
        WorkflowDefinition<TChildInput, TChildState, TChildFact, TChildOutcome> definition,
        WorkflowId id, TChildInput input)
        where TChildInput : notnull
        where TChildState : notnull
        where TChildFact : notnull
        where TChildOutcome : notnull
    {
        var result = ReadReply<StartResult<TChildOutcome>>(value => value switch
        {
            AwaitChildReply { Kind: AwaitChildReplyKind.Started } => new Started(),
            AwaitChildReply { Kind: AwaitChildReplyKind.AlreadyRunning } => new AlreadyRunning(),
            AwaitChildReply { Kind: AwaitChildReplyKind.AlreadyFinished, Value: TChildOutcome outcome } =>
                new AlreadyFinished<TChildOutcome>(outcome),
            _ => throw WrongResult(),
        });

        if (!result.IsCompleted && _work is { } work)
            Work = work.StartChild(definition, id, input, reply => Reply(reply switch
            {
                Started => new AwaitChildReply(AwaitChildReplyKind.Started),
                AlreadyRunning => new AwaitChildReply(AwaitChildReplyKind.AlreadyRunning),
                AlreadyFinished<TChildOutcome> finished => new AwaitChildReply(AwaitChildReplyKind.AlreadyFinished, finished.Outcome),
            }));

        return result;
    }

    /// <summary>
    /// Reads a child's typed status once. A running status returns immediately. A finished status includes
    /// the child's durable outcome and the time it finished.
    /// </summary>
    public WorkflowAwait<WorkflowAskResult<WorkflowStatus<TChildState, TChildOutcome>>> ObserveChild<TChildInput, TChildState, TChildFact, TChildOutcome>(
        WorkflowDefinition<TChildInput, TChildState, TChildFact, TChildOutcome> definition, WorkflowId id)
        where TChildInput : notnull
        where TChildState : notnull
        where TChildFact : notnull
        where TChildOutcome : notnull
    {
        var result = ReadReply<WorkflowStatus<TChildState, TChildOutcome>>(value => value switch
        {
            AwaitChildReply { Kind: AwaitChildReplyKind.NotStarted } => new WorkflowNotStarted(),
            AwaitChildReply { Kind: AwaitChildReplyKind.Running, Value: TChildState state, At: { } at } =>
                new WorkflowRunning<TChildState>(state, at),
            AwaitChildReply { Kind: AwaitChildReplyKind.Finished, Value: TChildOutcome outcome, At: { } at } =>
                new WorkflowFinished<TChildOutcome>(outcome, at),
            _ => throw WrongResult(),
        });

        if (!result.IsCompleted && _work is { } work)
            Work = work.ObserveChild(definition, id, reply => Reply(reply switch
            {
                WorkflowNotStarted => new AwaitChildReply(AwaitChildReplyKind.NotStarted),
                WorkflowRunning<TChildState> running => new AwaitChildReply(AwaitChildReplyKind.Running, running.State, running.Since),
                WorkflowFinished<TChildOutcome> finished => new AwaitChildReply(AwaitChildReplyKind.Finished, finished.Outcome, finished.At),
            }));
        return result;
    }

    private WorkflowAwait<WorkflowAskResult<TReply>> ReadReply<TReply>(Func<object?, TReply> decode) =>
        Read<WorkflowAskResult<TReply>>(WorkflowAwaitOperation.Ask, fact => fact.Kind switch
        {
            AwaitWorkflowFact.Replied => new WorkflowReplied<TReply>(decode(fact.Value)),
            AwaitWorkflowFact.Unanswered when fact.ObservedAt is { } at =>
                new WorkflowUnanswered((GaveUpReason)fact.Reason, fact.Error, at),
            _ => throw WrongResult(),
        });

    private static AwaitWorkflowFact Reply(object? value) => value is null or IUnion { Value: null }
        ? throw new InvalidOperationException("The awaited call replied with no value.")
        : new AwaitWorkflowFact(AwaitWorkflowFact.Replied, value);

    /// <summary>
    /// Waits until a fixed date using the workflow's durable reminder. Derive the date from recorded information,
    /// such as <see cref="WorkflowUnanswered.ObservedAt"/>, so the date is the same during recovery.
    /// </summary>
    public WorkflowAwait<Done> DelayUntil(DateTimeOffset at)
    {
        var result = Read(WorkflowAwaitOperation.Delay,
            fact => fact.Kind == AwaitWorkflowFact.TimeReached ? Done.Instance : throw WrongResult());
        if (!result.IsCompleted && _work is { } work)
            Work = work.Timer(at, new AwaitWorkflowFact(AwaitWorkflowFact.TimeReached));
        return result;
    }

    /// <summary>Commits a new checkpoint and starts a fresh phase.</summary>
    public Transition<TState, TOutcome> Next(TState checkpoint) => new NextTransition<TState>(checkpoint);

    /// <summary>Ends the workflow with an outcome.</summary>
    public Transition<TState, TOutcome> Finish(TOutcome outcome) => new FinishTransition<TOutcome>(outcome);

    private WorkflowAwait<TResult> Read<TResult>(WorkflowAwaitOperation operation, Func<AwaitWorkflowFact, TResult> read)
    {
        if (Pending is not null)
            throw new InvalidOperationException("Await each workflow operation before starting another.");
        if (_position < _completed.Length)
            return new WorkflowAwait<TResult>(read(_completed[_position++]));

        Pending = operation;
        return new WorkflowAwait<TResult>(MarkSuspended);
    }

    private void MarkSuspended() => Suspended = true;

    private InvalidOperationException WrongResult() =>
        new($"The result recorded at await {_position} is incompatible with the current phase.");
}

/// <summary>A workflow operation that resumes from a recorded result.</summary>
public readonly struct WorkflowAwait<T> : INotifyCompletion
{
    private readonly T? _value;
    private readonly Action? _suspend;

    internal WorkflowAwait(T value) => (_value, IsCompleted) = (value, true);
    internal WorkflowAwait(Action suspend) => _suspend = suspend;

    public bool IsCompleted { get; }
    public WorkflowAwait<T> GetAwaiter() => this;

    public T GetResult() => IsCompleted
        ? _value!
        : throw new InvalidOperationException("The workflow operation has no recorded result yet.");

    // The workflow evaluates the phase again after a result is journaled. No CLR continuation is retained.
    public void OnCompleted(Action continuation) =>
        (_suspend ?? throw new InvalidOperationException("This workflow await was not created by a phase."))();
}

public static class AwaitWorkflowExtensions
{
    /// <summary>Hosts an await workflow and validates the serializers for its checkpoint and signal protocol.</summary>
    public static AkkaConfigurationBuilder WithDurableWorkflow<TInput, TState, TSignal, TOutcome>(
        this AkkaConfigurationBuilder builder, AwaitWorkflow<TInput, TState, TSignal, TOutcome> workflow,
        ShardedHosting? sharding = null)
        where TInput : notnull
        where TState : notnull
        where TSignal : notnull
        where TOutcome : notnull
    {
        ArgumentNullException.ThrowIfNull(workflow);
        var typeName = new EntityTypeName(workflow.Definition.TypeName.Value);
        var hosted = builder.WithDurableWorkflow(workflow.Definition, sharding);
        return hosted.WithActors((system, _) =>
        {
            DurableEntityHostingExtensions.EnsureSerializable(
                system, "Await workflow", typeName, typeof(TState), typeof(TSignal));
            HostedWorkflowTargets.Register(system, typeof(WorkflowRegion<TInput, AwaitWorkflowState, AwaitWorkflowFact, TOutcome>),
                workflow.Definition.TypeName, (typeof(TState), typeof(TSignal)));
        });
    }
}
