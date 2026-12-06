using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using Akka.Actor;
using Akka.Event;

namespace Akka.Durable;

internal sealed partial class WorkflowRunActor<TInput, TSignal, TOutcome>
{
    private readonly Dictionary<string, (RunChildFinished Outcome, long Order)> _childInbox = new(StringComparer.Ordinal);
    private readonly HashSet<string> _receivedChildren = new(StringComparer.Ordinal);
    private bool _outcomeAcknowledged;
    private bool _sendingOutcome;
    private RunWake? _outcomeWake;

    private void ValidateChild(StartChild child)
    {
        var route = WorkTargetRoute.Get(Context.System, workflow: true, child.Address.Type);
        // Temporary workflow hosting can set this flag in alpha.4. Durable parents need crash-safe outcomes.
        if (route.IsTemporary || route.Outcome != child.Outcome || route.Input is null || !route.Input.IsInstanceOfType(child.Input))
            throw new InvalidOperationException($"Start requires a durable child with the expected protocol: {child.Address.Type}.");
        route.ValidateStart?.Invoke();
    }

    private async Task<object?> SendChildStart(StartChild child, int step, ActorSystem system,
        ImmutableDictionary<string, string>? headers, CancellationToken cancellation)
    {
        var route = WorkTargetRoute.Get(system, workflow: true, child.Address.Type);
        var parent = new RunParent(_type.Name.Value, _id.Value, step);
        var answer = await route.Ask(child.Address.Id, new RunStart(WorkValues.Encode(child.Input)!, parent), headers, cancellation)
            .ConfigureAwait(false);
        if (answer is not RunStartReply) throw new InvalidOperationException($"Invalid start reply from child {child.Address.Id}.");
        return child.Address.Id;
    }

    private void AcceptChildOutcome(RunChildFinished outcome)
    {
        var sender = Sender;
        if (_finished is not null)
        {
            _log.Info("Dropping outcome of child {0}/{1} because workflow {2} has finished", outcome.Type, outcome.Id, PersistenceId);
            sender.Tell(RunChildAck.Instance);
            return;
        }

        var expected = _steps.GetValueOrDefault(outcome.StartStep)?.Key ??
            (_current?.Step == outcome.StartStep ? _current.Key : null);
        if (expected is not { Kind: "Start" } || expected.Target != outcome.Type || expected.Operation != outcome.Id)
        {
            ReplyFailure(sender, new InvalidOperationException($"Workflow {PersistenceId} has no matching child at step {outcome.StartStep}."));
            return;
        }

        try
        {
            var route = WorkTargetRoute.Get(Context.System, workflow: true, outcome.Type);
            var value = WorkValues.Decode(outcome.Outcome);
            if (route.Outcome?.IsInstanceOfType(value) != true || value is IUnion { Value: null })
                throw new InvalidOperationException($"Child {outcome.Id} must deliver an outcome of type {route.Outcome}.");
        }
        catch (Exception error)
        {
            ReplyFailure(sender, error);
            return;
        }

        if (_receivedChildren.Contains(outcome.Id))
        {
            sender.Tell(RunChildAck.Instance);
            return;
        }
        if (_parked is not null)
        {
            ReplyFailure(sender, _parked);
            return;
        }
        Append(outcome, () =>
        {
            sender.Tell(RunChildAck.Instance);
            Advance();
        });
    }

    private void Join(WorkflowOperation operation, Action<Exception?>? reply, Action ready)
    {
        if (operation.Request is ChildAddress child)
        {
            if (_childInbox.TryGetValue(child.Id, out var result))
            {
                AnswerChild(operation, result.Outcome, reply);
                return;
            }
            EnsureUnconsumed(child);
        }
        else if (operation.Request is JoinChildren siblings)
        {
            var results = ImmutableArray.CreateBuilder<RunChildFinished>(siblings.Addresses.Length);
            foreach (var sibling in siblings.Addresses)
            {
                if (_childInbox.TryGetValue(sibling.Id, out var result)) results.Add(result.Outcome);
                else EnsureUnconsumed(sibling);
            }
            if (results.Count == siblings.Addresses.Length)
            {
                Answer(operation, WorkflowAnswerKind.Child, new ChildOutcomes(results.MoveToImmutable()), reply,
                    children: [.. siblings.Addresses.Select(address => address.Id)]);
                return;
            }
        }
        ready();
    }

    private void EnsureUnconsumed(ChildAddress child)
    {
        if (_receivedChildren.Contains(child.Id))
            throw new InvalidOperationException($"Child {child.Id} already supplied its outcome. Keep the outcome returned by the first await.");
    }

    private void AnswerChild(WorkflowOperation operation, RunChildFinished child, Action<Exception?>? reply) =>
        Answer(operation, WorkflowAnswerKind.Child, WorkValues.Decode(child.Outcome), reply, children: [child.Id]);

    private void Finish(TOutcome outcome, Action<Exception?>? reply)
    {
        var finished = new RunFinished(Encode(outcome)!, Now);
        if (_started!.Parent is null)
        {
            Append(finished, () => reply?.Invoke(null));
            return;
        }
        // Store the outbox wake before the outcome commits. A crash after the journal write can then activate
        // the child again. The journal contains the outcome and its acknowledgement only.
        Schedule(0, Now + _options.WorkTimeout + Retry.Default.First, () =>
            Append(finished, () => FlushChildOutcome(reply, null)), reply);
    }

    private void FlushChildOutcome(Action<Exception?>? reply, RunWake? fired)
    {
        if (_started!.Parent is not { } parent || _outcomeAcknowledged || _sendingOutcome ||
            (fired is { Step: not 0 } && _outcomeWake is not null))
        {
            reply?.Invoke(null);
            return;
        }

        void SendOutcome()
        {
            _sendingOutcome = true;
            var message = new RunChildFinished(_type.Name.Value, _id.Value, parent.Step, _finished!.Outcome);
            SendOutcomeAsync(Context.System, parent, message, _lifetime.Token).PipeTo(Self, Self,
                _ => new ChildDeliveryResult(null), error => new ChildDeliveryResult(error));
            reply?.Invoke(null);
        }

        if (_outcomeWake is not null) SendOutcome();
        else Schedule(0, Now + _options.WorkTimeout + Retry.Default.First, SendOutcome, reply);
    }

    private async Task<RunChildAck> SendOutcomeAsync(ActorSystem system, RunParent parent, RunChildFinished child,
        CancellationToken lifetime)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(lifetime);
        timeout.CancelAfter(_options.WorkTimeout);
        var route = WorkTargetRoute.Get(system, workflow: true, parent.Type);
        return (RunChildAck)await route.Ask(parent.Id, child, _started!.Headers, timeout.Token).ConfigureAwait(false);
    }

    private void SettleChildDelivery(ChildDeliveryResult result)
    {
        if (!_sendingOutcome) return;
        _sendingOutcome = false;
        if (result.Error is null)
        {
            Append(RunChildAck.Instance, static () => { }, settledWake: WakeKey(0));
            return;
        }
        _log.Warning(result.Error, "Workflow {0} could not deliver its outcome to its parent", PersistenceId);
        if (_outcomeWake is null)
            Schedule(0, Now + Retry.Default.First, static () => { }, null);
    }

    private sealed record ChildDeliveryResult(Exception? Error) : INoSerializationVerificationNeeded;
}
