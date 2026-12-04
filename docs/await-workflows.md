# Workflows with await

Use `AwaitWorkflow<TInput, TState, TSignal, TOutcome>` to write a durable workflow as short async phases. A phase starts at a checkpoint, receives signals or sends commands, and returns the next checkpoint or the outcome.

Declare the set of signals as a C# union. Use a switch expression with an arm for each signal. Adding a signal makes the build fail at an incomplete switch in the phase or a helper on the type that declares the workflow. See the [compiler checks](await-compiler-checks.md) for the supported forms.

```csharp
public readonly union CollectionSignal(Paid, ClosedWithoutCharge, VoidRequested);

static async Task<Transition<CollectionState, CollectionEnd>> Collect(
    CollectionState state,
    WorkflowAwaitContext<Bill, CollectionState, CollectionSignal, CollectionEnd> flow)
{
    return (await flow.Receive()) switch
    {
        Paid => flow.Finish(new CollectionEnd(CollectionOutcome.Paid)),
        ClosedWithoutCharge => flow.Finish(new CollectionEnd(CollectionOutcome.Closed)),
        VoidRequested => flow.Next(new CollectionState(Phase.Stopping))
    };
}
```

Host the definition with `WithDurableWorkflow(workflow)` and use `workflow.Get(services, id)` to obtain a typed ref. Call `Notify` with a signal and `GetStateAsync` to read the current checkpoint. An entity can use the [recorded workflow calls](starting-a-workflow-from-an-entity.md). Give the calls `workflow.Definition` and use `workflow.Signal(signal)` to build a notification from the same protocol.

`Get` checks that this workflow's name is hosted before it returns a ref. An actor system can host one await workflow for each pair of input and outcome types, because await workflows share the transport types for checkpoints and signals. Use a distinct input or outcome type for each workflow when those pairs would overlap.

Register the input, checkpoint, signal union and cases, and outcome with the application's serializers. The library registers the wire records it uses to store checkpoints and results.

## A command may have run when its reply is missing

`await flow.Ask(id, command)` uses the reply type declared by the entity's command. A `WorkflowReplied<TReply>` holds that reply. A `WorkflowUnanswered` means the send failed, timed out, or was interrupted before the answer reached the workflow. The entity may already have applied the command.

Choose the next step in the workflow. You can ask for the current state, receive a later settlement signal, or explicitly reissue a command that is safe to repeat. To wait before retrying, derive an absolute date from a recorded value and await `flow.DelayUntil(date)`. For example, use `unanswered.ObservedAt + retryInterval`. The existing durable reminder stores the wait. Other signals can arrive and remain queued during the delay.

If a signal can resolve the uncertainty before a retry, use `await flow.ReceiveUntil(date)`. It returns the oldest queued signal as `WorkflowSignalReceived<TSignal>`, or `WorkflowReceiveElapsed` when the deadline is taken. When a workflow reaches a timed receive after an ask, it offers already-held signals in arrival order before it takes the deadline. Use the same absolute date if you decide to receive again, so handling an unrelated signal leaves the original deadline in place.

## Signal order and the final outcome

An accepted signal is journaled. While an ask is in flight, the workflow holds signals and decides the ask result first. It keeps signals in arrival order through phase changes, delays, and restarts. Each `Receive` takes the oldest queued signal.

A phase can propose a finish while accepted signals are still waiting. The required `onSignal(checkpoint, proposedOutcome, signal)` callback decides them in the same order. Return `StayTransition` to accept the signal and keep the proposed outcome, `FinishTransition` to replace it, or `NextTransition` to continue at another checkpoint. If the callback replaces the outcome, the next signal sees the replacement.

## Keep a phase short and deterministic

The library can evaluate a phase again to find its next await or consume a recorded result. It uses the stored replies and signals to reach that point. Put application I/O in durable entities or their registered effect handlers. Inside the async phase, use the workflow's await operations with pure calculations and explicit checkpoints.

`Next` commits a new checkpoint and starts a fresh phase. It drops the preceding phase's completed awaits from the running state. Queued signals carry over. When changing the order or meaning of awaits, keep a compatible branch for existing checkpoints. A field on the checkpoint can select the branch.
