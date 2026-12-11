using System.Collections.Immutable;
using Akka.Actor;
using Akka.Event;
using Akka.Reminders;

namespace Akka.Durable;

internal sealed partial class EntityActor<TState, TCommand, TEvent>
{
    // This is a cache of the current entry's reminder. Recovery reads the original due time from the store.
    private DateTimeOffset? _stepWakeDue;

    private StepRunState StepState => (StepRunState)(object)State!;

    private void RestoreStepWake()
    {
        if (StepState is not { Step: { } step, Finished: null } state || !_definition.StepWorkflow!.HasWait(step))
            return;

        RunWhileStashing(async () =>
        {
            var key = new ReminderKey(StepWake.Key(state.Entry));
            var reminders = await Reminders.ListRemindersAsync(_lifetime.Token);
            _stepWakeDue = reminders.Reminders.FirstOrDefault(reminder => reminder.Key == key)?.When;
        });
    }


    private void StartStepRun(RunStart request, IActorRef origin, ImmutableDictionary<string, string>? headers)
    {
        var state = StepState;
        if (state.Step is not null)
        {
            origin.Tell(new RunStartReply(false, state.Finished), Self);
            return;
        }

        try
        {
            if (request.Parent is not null)
                throw new InvalidOperationException("Step workflows cannot start as child workflows.");
            var first = WorkValues.Decode(request.Input) ?? throw new ArgumentException("A first step record is required.");
            _definition.StepWorkflow!.RequireInitial(first);
            var plan = PlanStep(new(StepDecisionKind.Go, first), null, state, _timeProvider.Now);
            Commit(plan.Decision, origin, reminder: null, Trigger.WithHeaders(headers), plan.Records,
                then: () => origin.Tell(new RunStartReply(true), Self));
        }
        catch (Exception error)
        {
            RejectStepDecision(origin, reminder: null, error);
        }
    }

    private void SignalStepRun(RunSignal request, IActorRef origin, ImmutableDictionary<string, string>? headers)
    {
        var state = StepState;
        if (state.Seen.Contains(request.Id))
        {
            origin.Tell(new RunSignalReply(WorkflowSignalStatus.Duplicate), Self);
            return;
        }

        if (state.Step is null || state.Finished is not null)
        {
            var status = state.Step is null ? WorkflowSignalStatus.NotStarted : WorkflowSignalStatus.Closed;
            origin.Tell(new RunSignalReply(status), Self);
            return;
        }

        try
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(request.Id);
            var signal = WorkValues.Decode(request.Signal) ?? throw new ArgumentException("A signal record is required.");
            var now = _timeProvider.Now;
            var decision = _definition.StepWorkflow!.Signal(state.Step, signal, new StepContext(now));
            if (decision.Kind == StepDecisionKind.Ignore)
            {
                origin.Tell(new RunSignalReply(WorkflowSignalStatus.Accepted), Self);
                return;
            }

            var plan = PlanStep(decision, request.Id, state, now);
            Commit(plan.Decision, origin, reminder: null, Trigger.WithHeaders(headers), plan.Records,
                then: () => origin.Tell(new RunSignalReply(WorkflowSignalStatus.Accepted), Self));
        }
        catch (Exception error)
        {
            RejectStepDecision(origin, reminder: null, error);
        }
    }

    private void WakeStepRun(StepWake wake, ReminderEnvelope envelope)
    {
        var state = StepState;
        if (state.Step is null || state.Finished is not null || state.Entry != wake.Entry)
        {
            AckReminder(envelope);
            return;
        }

        try
        {
            var headers = FireTimer(envelope.Key.Name);
            var now = _timeProvider.Now;
            var decision = _definition.StepWorkflow!.Wake(state.Step, new StepContext(now));
            var plan = PlanStep(decision, signalId: null, state, now);
            Commit(plan.Decision, Context.System.DeadLetters, envelope, Trigger.ForWake(envelope.Key.Name, headers), plan.Records);
        }
        catch (Exception error)
        {
            RejectStepDecision(Context.System.DeadLetters, envelope, error);
        }
    }

    private void RejectStepDecision(IActorRef origin, ReminderEnvelope? reminder, Exception error)
    {
        var failure = FailDecision("step decision", origin, error);
        _log.Error(failure, "Could not decide step workflow {0}.", PersistenceId);
        if (reminder is not null) NackReminder(reminder, failure.Message);
    }

    private (Handled<TCommand, TEvent> Decision, ImmutableArray<object> Records) PlanStep(
        StepDecision decision, string? signalId, StepRunState state, DateTimeOffset now,
        ImmutableArray<object> records = default, long? answeredWork = null)
    {
        var workflow = _definition.StepWorkflow!;
        var effects = ImmutableArray.CreateBuilder<EntityEffect>();
        IStepEvent? change = null;
        if (decision.Kind is StepDecisionKind.Go or StepDecisionKind.Finish)
        {
            if (state.Step is { } previous && workflow.HasWait(previous))
                effects.Add(new CancelTimerEffect(StepWake.Key(state.Entry)));

            // Go and Finish retire the old entry. Only Stay keeps its work.
            var abandoned = _pending.Keys.Where(id => id != answeredWork)
                .Select(id => new WorkSettled(id, (int)WorkStage.Skipped));
            records = records.IsDefault ? [.. abandoned] : records.AddRange(abandoned);
        }

        switch (decision.Kind)
        {
            case StepDecisionKind.Go:
                var next = decision.Value!;
                var entry = Guid.NewGuid();
                var plan = workflow.Enter(next);
                if (plan.Wait is { } wait)
                    effects.Add(new ScheduleEffect(StepWake.Key(entry), wait, new StepWake(entry)));
                foreach (var work in plan.Work)
                    effects.Add(new WorkEffect(work));
                change = new StepMoved(next, entry, signalId);
                break;
            case StepDecisionKind.Stay:
                change = new StepMoved(decision.Value!, state.Entry, signalId);
                break;
            case StepDecisionKind.Finish:
                change = new StepFinished(decision.Value!, now, signalId);
                break;
        }

        return (new(change is null ? [] : [(TEvent)change], effects.ToImmutable()), records);
    }
}
