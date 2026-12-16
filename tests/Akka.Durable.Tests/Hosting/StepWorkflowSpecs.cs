using System.Threading.Channels;
using Akka.Actor;
using Akka.Cluster.Sharding;
using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Akka.Persistence.Sql.Hosting;
using LinqToDB;
using Akka.Reminders;
using Akka.Reminders.Storage;
using Akka.Serialization;
using Akka.Serialization.V2;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class StepWorkflowSpecs(ITestOutputHelper output) : DurableStepWorkflowTestKit(output)
{
    private static readonly TimeSpan Delay = TimeSpan.FromHours(1);
    private static readonly WorkflowName Name = new("step-check");
    private const string RedeliveryRoute = "step-redelivery";
    private readonly SwitchableReminderStorage _reminders = new();
    private readonly StepCheckService _service = new();
    private static readonly StepWorkflow<CheckStep, CheckSignal, CheckAnswer, CheckOutcome> Workflow = Definition();
    private static readonly StepWorkflow<Pausing, NoMessage, NoMessage, CheckedRun> InitialWait =
        new(new WorkflowName("initial-wait"), steps: steps => steps.Step<Pausing>(
            wait: step => step.ResumeOnWake ? TimeSpan.Zero : TimeSpan.FromDays(2),
            on: rules => rules.Wake((step, ctx) => ctx.Finish(new CheckedRun(step.Count, ctx.UtcNow)))));
    private static readonly StepWorkflow<Checking, NoMessage, CheckAnswer, CheckFailedRun> FailureWorkflow =
        new(new WorkflowName("step-give-up"), steps: steps => steps.Step<Checking>(
                enter: Issue,
                wait: _ => Delay,
                on: rules => rules
                    .Wake((_, ctx) => ctx.Finish(new CheckFailedRun("woke", null)))
                    .Answer<Checked>((_, _, ctx) => ctx.Finish(new CheckFailedRun("answered", null)))
                    .Answer<Unavailable>((_, failure, ctx) => ctx.Finish(new CheckFailedRun(failure.Reason, failure.Error)))),
            effects: e => e.Effect((EffectContext context, StepCheckService service, CheckEffect request) => service.Check(request, context.Delivery, context.Token),
                answer: (_, passed) => new Checked(passed),
                gaveUp: (_, failure) => new Unavailable(failure.Reason.ToString(), failure.Error),
                retry: Retry.Once, guard: (_, effect) => effect.Count != -2, notAfter: effect => effect.Count == -1 ? DateTimeOffset.UnixEpoch : null));
    private static readonly StepWorkflow<ForwardStop, NoMessage, StopAnswer, CheckedRun> Forwarder =
        new(new WorkflowName("forward-stop"), steps: steps => steps.Step<ForwardStop>(
            enter: step => Workflow.Of(new WorkflowId(step.Run)).Signal(new CancelCheck(),
                delivered: new StopSignalled(), notDelivered: new StopNotDelivered(),
                whenNotStarted: SignalWhenNotStarted.Acknowledge),
            on: rules => rules
                .Answer<StopSignalled>((_, _, ctx) => ctx.Finish(new CheckedRun(2, ctx.UtcNow)))
                .Answer<StopNotDelivered>((_, _, ctx) => ctx.Finish(new CheckedRun(3, ctx.UtcNow)))));

    private static StepWorkflow<CheckStep, CheckSignal, CheckAnswer, CheckOutcome> Definition(
        Func<Checking, WorkItem>? enter = null) =>
        new(Name, steps: steps => steps
                .Step<Checking>(enter: enter ?? Issue, on: rules => rules
                    .Answer<Checked>((step, answer, ctx) => answer.Passed
                        ? ctx.Stay(step with { Count = step.Count + 1 })
                        : ctx.Go(new Pausing(step.Count)), when: (step, _, _) => step.Count != 17)
                    .IgnoreAnswer<Checked>()
                    .Answer<Unavailable>((step, _, ctx) => ctx.Go(new Pausing(step.Count)))
                    .Signal<Advance>((step, advance, ctx) => ctx.Go(new Pausing(step.Count, advance.ResumeOnWake)))
                    .Signal<AdjustCheck>((step, adjust, ctx) => ctx.Stay(step with { Count = step.Count + adjust.Amount }),
                        when: (_, adjust, _) => adjust.Amount > 0)
                    .Ignore<AdjustCheck>()
                    .Signal<RouteCheck>((_, _, ctx) => ctx.Finish(new CheckedRun(1, ctx.UtcNow)),
                        when: (_, route, _) => route.Priority > 0)
                    .Signal<RouteCheck>((_, _, ctx) => ctx.Finish(new CheckedRun(2, ctx.UtcNow)),
                        when: (_, route, _) => route.Priority >= 0))
                .Step<Pausing>(wait: _ => Delay, on: rules => rules
                    .Ignore<AdjustCheck>()
                    .Ignore<RouteCheck>()
                    .Signal<Advance>((step, _, ctx) => ctx.Go(new Checking(step.Count)))
                    .Wake((step, ctx) => step.ResumeOnWake
                        ? ctx.Go(new Checking(step.Count + 1))
                        : ctx.Finish(new CheckedRun(step.Count, ctx.UtcNow))))
                .InEveryStep(rules => rules
                    .Signal<CancelCheck>((_, _, ctx) => ctx.Finish(new CheckedRun(-1, ctx.UtcNow)))
                    .Signal<RouteCheck>((_, _, ctx) => ctx.Finish(new CheckedRun(3, ctx.UtcNow)))),
            effects: e => e.Effect((EffectContext context, StepCheckService service, CheckEffect request) => service.Check(request, context.Delivery, context.Token),
                answer: (_, passed) => new Checked(passed),
                gaveUp: (_, _) => new Unavailable(), retry: Retry.Every(TimeSpan.FromMilliseconds(10), attempts: 3)));

    private static WorkItem Issue(Checking step) => Work.Issue(new CheckEffect(step.Count));

    protected override bool VerifyMessageSerialization => true;

    protected override IReminderStorage CreateReminderStorage(ActorSystem system) => _reminders;

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services)
    {
        base.ConfigureTestServices(context, services);
        services.AddSingleton(_service);
        // Adds a header only while RequestIdPropagator.Current is set, so other tests send plain messages.
        services.AddDurableHeaderPropagator<RequestIdPropagator>();
    }

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider) =>
        builder.WithCustomSerializer(StepCheckSerializer.CreateSerializerDetails).WithStepWorkflow(Workflow)
            .WithStepWorkflow(InitialWait)
            .WithStepWorkflow(Forwarder)
            .WithStepWorkflow(FailureWorkflow, options: EntityOptions.Default with { WorkTimeout = TimeSpan.FromSeconds(1) })
            .WithDurableEntity(SignalSender());

    [Fact]
    public async Task A_run_ref_reads_the_status_when_the_caller_has_headers()
    {
        var run = Run("status-with-headers");
        var ct = AskCancellation();
        var before = RequestIdPropagator.Current;
        RequestIdPropagator.Current = "request-7";
        try
        {
            Assert.Equal(WorkflowRunState.NotStarted, (await run.GetStatusAsync(ct)).State);
            Assert.IsType<Started>((await run.Start(new Checking(2), ct)).Value);
            var status = await run.GetStatusAsync(ct);
            Assert.Equal(WorkflowRunState.Running, status.State);
            Assert.Equal(new Checking(2), status.Step!.Value);
            Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new AdjustCheck(3), cancellationToken: ct));
            Assert.Equal(new Checking(5), (await run.GetStatusAsync(ct)).Step!.Value);
        }
        finally
        {
            RequestIdPropagator.Current = before;
        }
    }

    [Fact]
    public async Task Watch_started_before_the_run_yields_start_each_move_and_finish()
    {
        var run = Run("watch-before-start");
        var ct = AskCancellation();
        await using var watch = run.WatchStatusAsync(ct).GetAsyncEnumerator(ct);

        Assert.True(await watch.MoveNextAsync());
        Assert.Equal(WorkflowRunState.NotStarted, watch.Current.State.State);
        Assert.Null(watch.Current.State.NextWake);

        // Leave the reader idle while the actor commits several changes.
        await run.Start(new Checking(2), ct);
        await run.Signal(new AdjustCheck(3), cancellationToken: ct);
        await run.Signal(new Advance(), cancellationToken: ct);
        var wake = await Wake("watch-before-start");
        DeliverReminder(wake);
        await run.WaitForOutcome(ct);

        Assert.True(await watch.MoveNextAsync());
        Assert.Equal(WorkflowRunState.Running, watch.Current.State.State);
        Assert.Equal(new Checking(2), watch.Current.State.Step!.Value);
        Assert.Null(watch.Current.State.NextWake);
        Assert.True(await watch.MoveNextAsync());
        Assert.Equal(new Checking(5), watch.Current.State.Step!.Value);
        Assert.True(await watch.MoveNextAsync());
        Assert.Equal(new Pausing(5), watch.Current.State.Step!.Value);
        Assert.Equal(wake.DueTimeUtc, watch.Current.State.NextWake);
        Assert.True(await watch.MoveNextAsync());
        Assert.Equal(WorkflowRunState.Finished, watch.Current.State.State);
        Assert.Equal(new CheckedRun(5, UtcNow), watch.Current.State.Outcome!.Value);
        Assert.Equal(UtcNow, watch.Current.State.FinishedAt);
        Assert.Null(watch.Current.State.NextWake);
        Assert.False(await watch.MoveNextAsync());
    }

    [Fact]
    public async Task Watch_after_finish_yields_the_finished_snapshot_and_completes()
    {
        var run = Run("watch-finished");
        var ct = AskCancellation();
        await run.Start(new Checking(2), ct);
        await run.Signal(new CancelCheck(), cancellationToken: ct);
        await using var watch = run.WatchStatusAsync(ct).GetAsyncEnumerator(ct);

        Assert.True(await watch.MoveNextAsync());
        Assert.Equal(WorkflowRunState.Finished, watch.Current.State.State);
        Assert.Equal(new CheckedRun(-1, UtcNow), watch.Current.State.Outcome!.Value);
        Assert.False(await watch.MoveNextAsync());
    }

    [Fact]
    public async Task Cancelling_a_step_watch_ends_the_stream()
    {
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(AskCancellation());
        await using var watch = Run("watch-cancel").WatchStatusAsync(cancellation.Token).GetAsyncEnumerator(cancellation.Token);
        Assert.True(await watch.MoveNextAsync());

        var next = watch.MoveNextAsync().AsTask();
        await cancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => next);
    }

    [Fact]
    public async Task Wait_for_status_matches_the_current_snapshot_and_observes_each_live_change()
    {
        var run = Run("wait-for-status");
        var ct = AskCancellation();
        var subscribed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var seen = new List<object>();
        var wait = run.WaitForStatusAsync(status =>
        {
            if (status.State == WorkflowRunState.NotStarted) subscribed.TrySetResult();
            seen.Add(status.Step.Value ?? (object)status.State);
            return status.State == WorkflowRunState.Finished;
        }, ct);
        await subscribed.Task.WaitAsync(ct);

        await run.Start(new Checking(2), ct);
        await run.Signal(new AdjustCheck(3), cancellationToken: ct);
        await run.Signal(new Advance(), cancellationToken: ct);
        DeliverReminder(await Wake("wait-for-status"));

        var finished = await wait;
        Assert.Equal(new CheckedRun(5, UtcNow), finished.State.Outcome!.Value);
        Assert.Equal<object>([WorkflowRunState.NotStarted, new Checking(2), new Checking(5), new Pausing(5), new Pausing(5)], seen);
        Assert.Equal(finished, await run.WaitForStatusAsync(status => status.State == WorkflowRunState.Finished, ct));
    }

    [Fact]
    public async Task Cancelling_a_step_status_wait_ends_the_wait()
    {
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(AskCancellation());
        var subscribed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var wait = Run("wait-cancel").WaitForStatusAsync(_ =>
        {
            subscribed.TrySetResult();
            return false;
        }, cancellation.Token);
        await subscribed.Task.WaitAsync(cancellation.Token);
        await cancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => wait);
    }

    [Fact]
    public async Task Step_status_recovers_the_original_wake_time_after_reactivation()
    {
        var run = Run("recover-wake");
        var ct = AskCancellation();
        await run.Start(new Checking(2), ct);
        await run.Signal(new Advance(), cancellationToken: ct);
        var due = (await Wake("recover-wake")).DueTimeUtc;
        var actor = await Sys.ActorSelection("/user/durable-step-check/recover-wake/entity")
            .ResolveOne(TimeSpan.FromSeconds(5), ct);
        Watch(actor);
        actor.Tell(PoisonPill.Instance);
        await ExpectTerminatedAsync(actor, cancellationToken: ct);
        AdvanceClockTo(UtcNow.AddMinutes(10));

        var recovered = await run.WaitForStatusAsync(status => status.Step.Value is Pausing, ct);
        Assert.Equal(due, recovered.State.NextWake);
    }

    [Fact]
    public async Task A_step_answer_handler_receives_the_exception_message_from_the_give_up_mapper()
    {
        var ct = AskCancellation();
        var run = FailureWorkflow.Ref(Sys, new WorkflowId("step-exception"));
        await run.Start(new Checking(1), ct);
        var request = await _service.Requests.Reader.ReadAsync(ct);
        request.Complete.SetException(new InvalidOperationException("check service unavailable"));

        Assert.Equal(new CheckFailedRun("RetriesExhausted", "check service unavailable"), await run.WaitForOutcome(ct));
    }

    [Fact]
    public async Task A_guard_that_finishes_a_new_step_cancels_its_wake()
    {
        const string id = "guarded-step";
        var ct = AskCancellation();
        var run = FailureWorkflow.Ref(Sys, new WorkflowId(id));
        await run.Start(new Checking(-2), ct);

        Assert.Equal(new CheckFailedRun("GuardRejected", "The work guard rejected the attempt."), await run.WaitForOutcome(ct));
        Assert.Equal(0, _service.Calls);
        Assert.DoesNotContain(await _reminders.GetRemindersForEntityAsync(new ReminderEntity(FailureWorkflow.Name.Value, id), ct: ct),
            reminder => reminder.Message is StepWake);
    }

    [Fact]
    public async Task Restart_after_the_give_up_write_fails_reports_outcome_unknown_with_an_error()
    {
        var ct = AskCancellation();
        var run = FailureWorkflow.Ref(Sys, new WorkflowId("step-restart"));
        await run.Start(new Checking(1), ct);
        var request = await _service.Requests.Reader.ReadAsync(ct);
        var actor = await Sys.ActorSelection("/user/durable-step-give-up/step-restart/entity")
            .ResolveOne(TimeSpan.FromSeconds(5), ct);
        Watch(actor);

        await WithJournalWrite(write => write.Fail(), async () =>
        {
            request.Complete.SetException(new InvalidOperationException("lost on restart"));
            await ExpectTerminatedAsync(actor, cancellationToken: ct);
        });

        Assert.Equal(new CheckFailedRun("OutcomeUnknown", "The work outcome is unknown."), await run.WaitForOutcome(ct));
        Assert.Equal(1, _service.Calls);
    }

    [Fact]
    public async Task A_timed_out_attempt_reports_an_unknown_outcome_with_an_error()
    {
        var ct = AskCancellation();
        var run = FailureWorkflow.Ref(Sys, new WorkflowId("step-timeout"));
        await run.Start(new Checking(1), ct);
        await _service.Requests.Reader.ReadAsync(ct);

        var outcome = await run.WaitForOutcome(ct);
        Assert.Equal("OutcomeUnknown", outcome.Reason);
        Assert.Equal("Effect did not complete within 00:00:01.", outcome.Error);
    }

    [Theory]
    [InlineData(WorkGiveUpReason.GuardRejected, null, "The work guard rejected the attempt.")]
    [InlineData(WorkGiveUpReason.DeadlineExpired, null, "The work deadline expired.")]
    [InlineData(WorkGiveUpReason.RetriesExhausted, null, "The work retries were exhausted.")]
    [InlineData(WorkGiveUpReason.OutcomeUnknown, null, "The work outcome is unknown.")]
    [InlineData(WorkGiveUpReason.RetriesExhausted, "offline", "offline")]
    public void Scenario_drives_the_give_up_mapper(WorkGiveUpReason reason, string? error, string expected)
    {
        StepScenario.For(FailureWorkflow).Given(new Checking(1))
            .WhenGaveUp(new CheckEffect(1), reason, error)
            .ThenFinishedWith(new CheckFailedRun(reason.ToString(), expected));
    }

    [Fact]
    public async Task Pending_work_status_shows_the_retry_and_its_last_error()
    {
        var run = Run("pending-retry");
        var ct = AskCancellation();
        var scheduled = run.WaitForStatusAsync(s => s.PendingWork.Any(work => work.NextTry is not null), ct);
        await run.Start(new Checking(4), ct);
        var request = await _service.Requests.Reader.ReadAsync(ct);
        var inFlight = Assert.Single((await run.GetStatusAsync(ct)).PendingWork);
        Assert.Equal(new StepPendingWork(new CheckEffect(4), 1, null, null), inFlight);
        request.Complete.SetException(new InvalidOperationException("offline"));

        var pending = Assert.Single((await scheduled).State.PendingWork);
        Assert.Equal(new StepPendingWork(new CheckEffect(4), 1, UtcNow.AddMilliseconds(10), "offline"), pending);
        DeliverReminder(Assert.Single(await Stored("pending-retry"), r => r.Message is WorkWake));
        var retry = await _service.Requests.Reader.ReadAsync(ct);
        Assert.Equal(request.Delivery with { Attempt = 2 }, retry.Delivery);
        Assert.Equal(new StepPendingWork(new CheckEffect(4), 2, null, "offline"),
            Assert.Single((await run.GetStatusAsync(ct)).PendingWork));
        retry.Complete.SetResult(true);
        Assert.Empty((await run.WaitForStatusAsync(status => status.Step.Value is Checking { Count: 5 }, ct)).State.PendingWork);
    }

    [Fact]
    public async Task An_ignored_signal_ID_survives_a_restart()
    {
        const string id = "ignored-id-recovery";
        var ct = AskCancellation();
        var run = Run(id);
        await run.Start(new Checking(4), ct);
        await run.Signal(new Advance(), cancellationToken: ct);
        var reminder = await Wake(id);
        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new AdjustCheck(-1), "ignored", ct));
        var actor = await Sys.ActorSelection($"/user/durable-step-check/{id}/entity").ResolveOne(TimeSpan.FromSeconds(5), ct);
        Watch(actor);
        actor.Tell(PoisonPill.Instance);
        await ExpectTerminatedAsync(actor, cancellationToken: ct);

        var status = (await run.WaitForStatusAsync(_ => true, ct)).State;
        Assert.Equal(WorkflowSignalStatus.Duplicate, await run.Signal(new AdjustCheck(2), "ignored", ct));
        Assert.Equal(new Pausing(4), status.Step.Value);
        Assert.Equal(reminder.DueTimeUtc, status.NextWake);
        Assert.Empty(status.PendingWork);
        Assert.Equal(1, _service.Calls);
    }

    [Fact]
    public void Finds_the_step_effect_registration_by_exact_type()
    {
        var expected = Assert.Single(Workflow.RegisteredEffects);
        var registration = Assert.IsType<RegisteredEffect>(Workflow.FindRegisteredEffect<CheckEffect>());
        Assert.Equal(expected.EffectType, registration.EffectType);
        Assert.Equal(expected.Manifest, registration.Manifest);
        Assert.Equal(expected.Retry, registration.Retry);
        Assert.Null(Workflow.FindRegisteredEffect<OtherCheckEffect>());
    }

    [Fact]
    public async Task The_initial_wait_uses_the_clock_set_before_start()
    {
        var start = UtcNow.AddDays(-1);
        var due = start.AddDays(2);
        AdvanceClockTo(start);

        var id = new WorkflowId("wait-first");
        var run = InitialWait.Ref(Sys, id);
        await run.Start(new Pausing(5), AskCancellation());
        var reminder = Assert.Single(await _reminders.GetRemindersForEntityAsync(
            new ReminderEntity(InitialWait.Name.Value, id.Value), ct: AskCancellation()));
        Assert.Equal(due, reminder.DueTimeUtc);

        DeliverReminder(reminder);
        Assert.Equal(new CheckedRun(5, due), await run.WaitForOutcome(AskCancellation()));
    }

    [Fact]
    public async Task A_zero_delay_wake_can_finish_an_initial_step_without_work_or_signals()
    {
        var run = InitialWait.Ref(Sys, new WorkflowId("finish-on-entry"));
        await run.Start(new Pausing(5, ResumeOnWake: true), AskCancellation());
        Assert.Equal(new CheckedRun(5, UtcNow), await run.WaitForOutcome(AskCancellation()));
    }

    private static EntityDefinition<Checking, StopStep, Checking, StopOutcome> SignalSender() =>
        new(new EntityTypeName("step-sender"), _ => new(0),
            (_, command, ctx) =>
            {
                var id = new WorkflowId(command.Run);
                var target = command.Kind == SenderWork.SignalViaTestRoute
                    ? new WorkflowTarget<CheckSignal>(new WorkflowName(RedeliveryRoute), id, Workflow.SignalCase)
                    : Workflow.Of(id);
                return ctx.Persist(new Checking(1)).Then(command.Kind switch
                {
                    SenderWork.Start => Workflow.Start(id, new Checking(3)),
                    SenderWork.StartWithOutcome => Work.Issue(new StartStepAndWait(command.Run)),
                    _ => target.Signal(new CancelCheck(), whenNotStarted: SignalWhenNotStarted.Acknowledge,
                        delivered: command.WrongOutcome == "delivered" ? new Checked(true) : new StopSignalled(),
                        notDelivered: command.WrongOutcome == "notDelivered" ? new Checked(true) : new StopNotDelivered()),
                });
            },
            (_, outcome, ctx) => outcome switch
            {
                CheckEnded ended => ctx.Persist(new Checking(ended.Count)),
                StopSignalled => ctx.Persist(new Checking(2)),
                StopNotDelivered => ctx.Persist(new Checking(3)),
            },
            (_, next) => next,
            effects: e => e.WorkflowEffect((StartStepAndWait start) =>
                    Workflow.StartWithOutcome(new WorkflowId(start.Run), new Checking(3)),
                answer: (_, outcome) => new CheckEnded(((CheckedRun)outcome.Value!).Count)));

    [Fact]
    public void Scenario_checks_entry_work_answers_signals_and_clock()
    {
        var scenario = StepScenario.For(Definition()).At(DateTimeOffset.UnixEpoch);
        scenario.WhenStarted(new Checking(2)).ThenMovedTo(new Checking(2)).ThenIssued(new CheckEffect(2));
        scenario.Given(new Checking(2)).WhenAnswer(new Checked(true)).ThenStayedWith(new Checking(3)).ThenIssued();
        scenario.Given(new Checking(2)).WhenAnswer(new Unavailable()).ThenMovedTo(new Pausing(2)).ThenIssued();
        scenario.Given(new Checking(2)).WhenSignal(new AdjustCheck(-2)).ThenIgnored().ThenIssued();
        scenario.Given(new Checking(2), "used").WhenSignal(new Advance(), "used").ThenIgnored();
        scenario.Given(new Pausing(2)).WhenSignal(new CancelCheck())
            .ThenFinishedWith(new CheckedRun(-1, DateTimeOffset.UnixEpoch));
        scenario.Given(new Pausing(2)).WhenWake().ThenFinishedWith(new CheckedRun(2, DateTimeOffset.UnixEpoch));
    }

    [Fact]
    public async Task An_ignored_signal_keeps_its_id_and_redelivery_does_not_decide_it_again()
    {
        var run = Run("signals");
        Assert.IsType<Started>((await run.Start(new Checking(2), AskCancellation())).Value);
        Assert.IsType<AlreadyRunning>((await run.Start(new Checking(40), AskCancellation())).Value);
        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new AdjustCheck(-2), "reused", AskCancellation()));
        Assert.Equal(WorkflowSignalStatus.Duplicate, await run.Signal(new AdjustCheck(3), "reused", AskCancellation()));
        Assert.Equal(new Checking(2), (await run.GetStatusAsync(AskCancellation())).Step.Value);
        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new AdjustCheck(3), "new", AskCancellation()));

        var route = WorkTargetRoute.Get(Sys, true, Name.Value);
        await Assert.ThrowsAsync<ArgumentException>(() =>
            route.Actor.Ask<object>(new ShardingEnvelope("signals", new Checked(true)), AskCancellation()));
        Assert.Equal(new Checking(5), (await run.GetStatusAsync(AskCancellation())).Step!.Value);

        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new Advance(), "advance", AskCancellation()));
        var reminder = await Wake("signals");
        var outcome = run.WaitForOutcome(AskCancellation());
        DeliverReminder(reminder);
        Assert.Equal(new CheckedRun(5, UtcNow), (await outcome).Value);
        Assert.Equal(WorkflowSignalStatus.Duplicate, await run.Signal(new Advance(), "advance", AskCancellation()));
        Assert.Equal(WorkflowSignalStatus.Closed, await run.Signal(new Advance(), "late", AskCancellation()));
        var again = Assert.IsType<AlreadyFinished<CheckOutcome>>((await run.Start(new Checking(9), AskCancellation())).Value);
        Assert.Equal(new CheckedRun(5, UtcNow), again.Outcome.Value);
        Assert.Equal(2, _reminders.Writes("signals"));
    }

    [Fact]
    public async Task Stay_stores_new_data_and_keeps_the_current_work_without_reissuing_it()
    {
        const string id = "stay";
        var run = Run(id);
        await run.Start(new Checking(2), AskCancellation());
        var request = await _service.Requests.Reader.ReadAsync(AskCancellation());
        var before = await ReadRun(id);

        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new AdjustCheck(3), "adjust", AskCancellation()));
        Assert.Equal(new Checking(5), (await run.GetStatusAsync(AskCancellation())).Step!.Value);
        Assert.Equal(before.SequenceNr + 1, (await ReadRun(id)).SequenceNr);
        Assert.Single((await AskRun<PendingWorkReply>(id, GetPendingWork.Instance)).Groups);

        request.Complete.SetResult(false);
        await AwaitAssertAsync(async () =>
            Assert.Equal(new Pausing(5), (await run.GetStatusAsync(AskCancellation())).Step!.Value), cancellationToken: TestCancellation);
        Assert.Equal(1, _service.Calls);
    }

    [Theory]
    [InlineData("both guards match and the first wins over the common rule", 1, 1)]
    [InlineData("the first guard fails and the second wins", 0, 2)]
    [InlineData("both guards fail and the common rule wins", -1, 3)]
    public async Task Guards_try_local_rules_in_order_then_fall_back_to_InEveryStep(string _, int priority, int expected)
    {
        var run = Run("guards");
        await run.Start(new Checking(5), AskCancellation());
        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new RouteCheck(priority), "route", AskCancellation()));
        Assert.Equal(new CheckedRun(expected, UtcNow), (await run.WaitForOutcome(AskCancellation())).Value);
    }

    [Fact]
    public async Task A_steps_own_signal_rule_takes_precedence_over_InEveryStep()
    {
        const string id = "local-rule";
        var run = Run(id);
        await run.Start(new Checking(5), AskCancellation());
        await run.Signal(new Advance(), "wait", AskCancellation());
        var before = await ReadRun(id);

        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new RouteCheck(1), "route", AskCancellation()));
        AssertSameRun((before.View, before.SequenceNr + 1), await ReadRun(id));
        Assert.Equal(WorkflowRunState.Running, (await run.GetStatusAsync(AskCancellation())).State);
    }

    [Fact]
    public async Task IgnoreAnswer_settles_work_and_Ignore_only_writes_a_new_signal_id()
    {
        const string id = "ignore";
        var run = Run(id);
        await run.Start(new Checking(17), AskCancellation());
        var request = await _service.Requests.Reader.ReadAsync(AskCancellation());
        var before = await ReadRun(id);

        request.Complete.SetResult(true);
        await AwaitAssertAsync(async () =>
            Assert.Empty((await AskRun<PendingWorkReply>(id, GetPendingWork.Instance)).Groups),
            cancellationToken: TestCancellation);
        var settled = await ReadRun(id);
        Assert.Equal(new CheckEffect(17), Assert.Single(before.View.PendingWork).Effect);
        Assert.Equal(before.View.Step, settled.View.Step);
        Assert.Equal(before.View.NextWake, settled.View.NextWake);
        Assert.Empty(settled.View.PendingWork);
        Assert.Equal(before.SequenceNr + 1, settled.SequenceNr);
        Assert.Empty(await Stored(id));

        for (var delivery = 0; delivery < 2; delivery++)
        {
            Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new AdjustCheck(-1), cancellationToken: AskCancellation()));
            AssertSameRun(settled, await ReadRun(id));
        }

        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new AdjustCheck(-1), "ignored", AskCancellation()));
        var recorded = await ReadRun(id);
        Assert.Equal(settled.View, recorded.View);
        Assert.Equal(settled.SequenceNr + 1, recorded.SequenceNr);
        Assert.Equal(WorkflowSignalStatus.Duplicate, await run.Signal(new AdjustCheck(2), "ignored", AskCancellation()));
        AssertSameRun(recorded, await ReadRun(id));

        await run.Signal(new Advance(), cancellationToken: AskCancellation());
        Assert.Equal(new Pausing(17), (await run.GetStatusAsync(AskCancellation())).Step!.Value);
        Assert.Equal(recorded.SequenceNr + 1, (await ReadRun(id)).SequenceNr);
    }

    [Fact]
    public async Task A_wait_wakes_at_its_due_time_and_an_earlier_entry_of_the_same_step_is_acked()
    {
        const string id = "wait";
        var run = Run(id);
        await run.Start(new Checking(5), AskCancellation());
        await run.Signal(new Advance(ResumeOnWake: true), "wait-first", AskCancellation());
        var old = await Wake(id);
        Assert.Equal(UtcNow + Delay, old.DueTimeUtc);

        Assert.True(await _reminders.MarkRemindersAsAwaitingAckAsync(
            [new(old.Entity, old.Key, old.DueTimeUtc, old.DueTimeUtc, old.DueTimeUtc + Delay)], AskCancellation()));
        _reminders.RefuseRemovalOf = old.Key.Name;
        await run.Signal(new Advance(), "leave-wait", AskCancellation());
        AdvanceClockTo(UtcNow + TimeSpan.FromMinutes(1));
        await run.Signal(new Advance(ResumeOnWake: true), "wait-again", AskCancellation());
        var current = Assert.Single(await Stored(id), reminder => reminder.Message is StepWake && reminder.Key != old.Key);
        Assert.Equal(UtcNow + Delay, current.DueTimeUtc);
        var before = await ReadRun(id);
        Assert.Equal(new Pausing(5, ResumeOnWake: true), (await run.GetStatusAsync(AskCancellation())).Step!.Value);

        DeliverReminder(old);
        await AwaitAssertAsync(async () =>
        {
            var status = await _reminders.GetReminderOccurrenceStatusAsync(old.Entity, old.Key, old.DueTimeUtc, AskCancellation());
            Assert.Equal(ReminderCompletionStatus.Delivered, status?.CompletionStatus);
        }, cancellationToken: TestCancellation);
        AssertSameRun(before, await ReadRun(id));

        DeliverReminder(current);
        await AwaitAssertAsync(async () =>
            Assert.Equal(new Checking(6), (await run.GetStatusAsync(AskCancellation())).Step!.Value), cancellationToken: TestCancellation);
        Assert.Equal(current.DueTimeUtc, UtcNow);
    }

    [Fact]
    public async Task A_duplicate_signal_after_its_move_writes_nothing()
    {
        const string id = "duplicate";
        var run = Run(id);
        await run.Start(new Checking(5), AskCancellation());
        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new Advance(), "move", AskCancellation()));
        Assert.Equal(new Pausing(5), (await run.GetStatusAsync(AskCancellation())).Step!.Value);
        var before = await ReadRun(id);
        Assert.Equal(WorkflowSignalStatus.Duplicate, await run.Signal(new Advance(), "move", AskCancellation()));
        AssertSameRun(before, await ReadRun(id));
    }

    [Fact]
    public async Task A_plain_work_answer_is_refused_without_a_write()
    {
        const string id = "plain-answer";
        var run = Run(id);
        await run.Start(new Checking(5), AskCancellation());
        await _service.Requests.Reader.ReadAsync(AskCancellation());
        var before = await ReadRun(id);
        var error = await Assert.ThrowsAsync<ArgumentException>(() => AskRun<object>(id, new Checked(true)));
        Assert.Contains("Work answers come from recorded work.", error.Message);
        AssertSameRun(before, await ReadRun(id));
    }

    [Fact]
    public async Task Start_returns_AlreadyRunning_or_the_stored_outcome_without_a_write()
    {
        const string id = "start-once";
        var run = Run(id);
        Assert.IsType<Started>((await run.Start(new Checking(5), AskCancellation())).Value);
        var running = await ReadRun(id);
        Assert.IsType<AlreadyRunning>((await run.Start(new Checking(7), AskCancellation())).Value);
        AssertSameRun(running, await ReadRun(id));

        await run.Signal(new CancelCheck(), cancellationToken: AskCancellation());
        var stored = await run.WaitForOutcome(AskCancellation());
        var finished = await ReadRun(id);
        AdvanceClockTo(UtcNow + Delay);
        var again = Assert.IsType<AlreadyFinished<CheckOutcome>>((await run.Start(new Checking(7), AskCancellation())).Value);
        Assert.Equal(stored, again.Outcome);
        AssertSameRun(finished, await ReadRun(id));
    }

    [Theory]
    [InlineData("reminder schedule refused")]
    [InlineData("journal rejects move")]
    [InlineData("journal fails move")]
    public async Task A_failed_move_preserves_the_step_and_does_not_consume_the_signal(string failure)
    {
        var run = Run("failed-move");
        await run.Start(new Checking(3), AskCancellation());
        async Task SignalFails() => await Assert.ThrowsAnyAsync<Exception>(() => run.Signal(new Advance(), "retry", AskCancellation()));

        if (failure == "reminder schedule refused")
        {
            _reminders.Failing = true;
            await SignalFails();
            _reminders.Failing = false;
            Assert.Equal(1, _reminders.FailedWrites);
        }
        else if (failure == "journal rejects move")
            await WithJournalWrite(write => write.Reject(), SignalFails);
        else
        {
            var actor = await Sys.ActorSelection("/user/durable-step-check/failed-move/entity")
                .ResolveOne(TimeSpan.FromSeconds(5), AskCancellation());
            Watch(actor);
            await WithJournalWrite(write => write.Fail(), SignalFails);
            await ExpectTerminatedAsync(actor, cancellationToken: AskCancellation());
        }

        await AwaitAssertAsync(async () =>
        {
            using var attempt = CancellationTokenSource.CreateLinkedTokenSource(TestCancellation);
            attempt.CancelAfter(TimeSpan.FromMilliseconds(500));
            Assert.Equal(new Checking(3), (await run.GetStatusAsync(attempt.Token)).Step!.Value);
        }, cancellationToken: TestCancellation);
        var stale = (await Stored("failed-move")).Where(reminder => reminder.Message is StepWake).ToArray();
        Assert.Equal(failure == "reminder schedule refused" ? 0 : 1, stale.Length);
        foreach (var reminder in stale)
        {
            DeliverReminder(reminder);
            Assert.Equal(new Checking(3), (await run.GetStatusAsync(AskCancellation())).Step!.Value);
        }
        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new Advance(), "retry", AskCancellation()));
        Assert.Equal(new Pausing(3), (await run.GetStatusAsync(AskCancellation())).Step!.Value);
    }

    [Fact]
    public async Task A_failed_cancel_leaves_a_stale_wake_after_the_finish()
    {
        var run = Run("failed-cancel");
        await run.Start(new Checking(3), AskCancellation());
        await run.Signal(new Advance(), cancellationToken: AskCancellation());
        var old = await Wake("failed-cancel");
        _reminders.RefuseRemovalOf = old.Key.Name;
        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new CancelCheck(), cancellationToken: AskCancellation()));
        Assert.Equal(1, _reminders.FailedRemovals);
        var finished = await run.WaitForOutcome(AskCancellation());
        DeliverReminder(old);
        Assert.Equal(finished.Value, (await run.WaitForOutcome(AskCancellation())).Value);
        Assert.Equal(-1, Assert.IsType<CheckedRun>(finished.Value).Count);
    }

    [Fact]
    public async Task A_failed_answer_decision_holds_the_answer_without_another_attempt()
    {
        var run = Run("answer-retry");
        await run.Start(new Checking(7), AskCancellation());
        var first = await _service.Requests.Reader.ReadAsync(AskCancellation());
        _reminders.Failing = true;
        first.Complete.SetResult(false);
        await AwaitAssertAsync(() => Assert.Equal(1, _reminders.FailedWrites), cancellationToken: TestCancellation);
        Assert.Equal(new Checking(7), (await run.GetStatusAsync(AskCancellation())).Step!.Value);
        _reminders.Failing = false;
        await AwaitAssertAsync(async () =>
            Assert.Equal(new Pausing(7), (await run.GetStatusAsync(AskCancellation())).Step!.Value), cancellationToken: TestCancellation);
        Assert.False(_service.Requests.Reader.TryRead(out _));
    }

    [Theory]
    [InlineData(WorkflowSignalStatus.Accepted, 2)]
    [InlineData(WorkflowSignalStatus.Closed, 3)]
    [InlineData(WorkflowSignalStatus.NotStarted, 3)]
    public async Task A_signal_selects_the_entity_outcome_for_its_status(WorkflowSignalStatus status, int count)
    {
        var run = Run("signal-target");
        if (status != WorkflowSignalStatus.NotStarted)
            await run.Start(new Checking(3), AskCancellation());
        if (status == WorkflowSignalStatus.Closed)
            await run.Signal(new CancelCheck(), "already-closed", AskCancellation());
        var sender = DurableEntityRef<StopStep, Checking, Checking>("signal-origin");
        var command = new StopStep("signal-target");
        var scenario = DeciderScenario.For(SignalSender());
        scenario.Given(new Checking(1)).WhenAnswered(Assert.Single(scenario.When(command).Work), status)
            .ThenPersisted(new Checking(count));
        sender.Tell(command);
        var settled = await sender.WaitForStateAsync(state => state.Count == count, AskCancellation());
        Assert.Equal(4, settled.SequenceNr); // Initial event and stored signal, followed by outcome event and settlement.
        Assert.Equal(status == WorkflowSignalStatus.NotStarted ? WorkflowRunState.NotStarted : WorkflowRunState.Finished,
            (await run.GetStatusAsync(AskCancellation())).State);
    }

    [Fact]
    public async Task A_redelivered_signal_gets_Duplicate_and_persists_the_delivered_outcome_once()
    {
        var run = Run("redelivery-target");
        await run.Start(new Checking(3), AskCancellation());
        var proxy = CreateTestProbe();
        var route = WorkTargetRoute.Get(Sys, workflow: true, Name.Value);
        WorkTargetRoute.Register(Sys, workflow: true, RedeliveryRoute, route with { Actor = proxy.Ref });
        var sender = DurableEntityRef<StopStep, Checking, Checking>("redelivery-origin");
        sender.Tell(new StopStep("redelivery-target", Kind: SenderWork.SignalViaTestRoute));

        var first = Assert.IsType<RunSignal>((await proxy.ExpectMsgAsync<ShardingEnvelope>(
            cancellationToken: AskCancellation())).Message);
        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new CancelCheck(), first.Id, AskCancellation()));
        proxy.Reply(new Status.Failure(new InvalidOperationException("The first acknowledgement was lost.")));

        var retry = Assert.IsType<RunSignal>((await proxy.ExpectMsgAsync<ShardingEnvelope>(
            cancellationToken: AskCancellation())).Message);
        Assert.Equal(first.Id, retry.Id);
        var status = await run.Signal(new CancelCheck(), retry.Id, AskCancellation());
        Assert.Equal(WorkflowSignalStatus.Duplicate, status);
        proxy.Reply(new RunSignalReply(status));

        var settled = await sender.WaitForStateAsync(state => state.Count == 2, AskCancellation());
        Assert.Equal(5, settled.SequenceNr); // One attempt record and one outcome event.
        Assert.Empty(await sender.GetPendingWorkAsync(AskCancellation()));
        Assert.Equal(-1, Assert.IsType<CheckedRun>((await run.WaitForOutcome(AskCancellation())).Value).Count);
    }

    [Theory]
    [InlineData(WorkflowSignalStatus.Accepted, 2)]
    [InlineData(WorkflowSignalStatus.NotStarted, 3)]
    public async Task A_step_can_handle_a_signal_acknowledgement_as_a_work_answer(WorkflowSignalStatus status, int count)
    {
        if (status == WorkflowSignalStatus.Accepted)
            await Run("forwarded").Start(new Checking(3), AskCancellation());

        var first = new ForwardStop("forwarded");
        var scenario = StepScenario.For(Forwarder).At(UtcNow);
        var work = Assert.Single(scenario.WhenStarted(first).Work);
        scenario.Given(first).WhenAnswer(work, status).ThenFinishedWith(new CheckedRun(count, UtcNow));

        var run = Forwarder.Ref(Sys, new WorkflowId("forwarder"));
        await run.Start(first, AskCancellation());
        Assert.Equal(new CheckedRun(count, UtcNow), await run.WaitForOutcome(AskCancellation()));
    }

    [Fact]
    public void A_decider_can_assert_a_step_workflow_start()
    {
        var decision = DeciderScenario.For(SignalSender()).When(new StopStep("to-start", Kind: SenderWork.Start));
        decision.Start(Workflow, new WorkflowId("to-start"), new Checking(3));
        Assert.Throws<DurableTestException>(() => decision.Start(Workflow, new WorkflowId("to-start"), new Checking(4)));
        Assert.Throws<DurableTestException>(() => decision.Start(Workflow, new WorkflowId("other"), new Checking(3)));
    }

    [Theory]
    [InlineData(SenderWork.Start)]
    [InlineData(SenderWork.StartWithOutcome)]
    public async Task An_entity_can_start_a_step_run_and_optionally_get_its_outcome(SenderWork work)
    {
        var run = Run("entity-started");
        var sender = DurableEntityRef<StopStep, Checking, Checking>("start-origin");
        sender.Tell(new StopStep("entity-started", Kind: work));
        await AwaitAssertAsync(async () =>
            Assert.Equal(new Checking(3), (await run.GetStatusAsync(AskCancellation())).Step!.Value), cancellationToken: TestCancellation);
        await run.Signal(new CancelCheck(), cancellationToken: AskCancellation());
        Assert.Equal(-1, Assert.IsType<CheckedRun>((await run.WaitForOutcome(AskCancellation())).Value).Count);
        if (work == SenderWork.StartWithOutcome)
            await sender.WaitForStateAsync(state => state.Count == -1, AskCancellation());
        else
        {
            await AwaitAssertAsync(async () => Assert.Empty(await sender.GetPendingWorkAsync(AskCancellation())),
                cancellationToken: TestCancellation);
            Assert.Equal(1, (await sender.GetStateAsync(AskCancellation())).State.Count);
        }
    }

    [Fact]
    public async Task Effects_that_start_different_runs_and_wait_for_their_outcomes_do_not_wait_for_each_other()
    {
        // Each effect stays pending until its run finishes. Its receiver is that run, not the effect type, so the
        // second run starts while the first still runs.
        var (first, second) = (Run("waits-1"), Run("waits-2"));
        var sender = DurableEntityRef<StopStep, Checking, Checking>("start-two");
        sender.Tell(new StopStep("waits-1", Kind: SenderWork.StartWithOutcome));
        sender.Tell(new StopStep("waits-2", Kind: SenderWork.StartWithOutcome));

        foreach (var run in new[] { first, second })
            await AwaitAssertAsync(async () =>
                Assert.Equal(new Checking(3), (await run.GetStatusAsync(AskCancellation())).Step!.Value),
                cancellationToken: TestCancellation);
        Assert.Equal(WorkflowRunState.Running, (await first.GetStatusAsync(AskCancellation())).State);

        foreach (var run in new[] { first, second })
            await run.Signal(new CancelCheck(), cancellationToken: AskCancellation());
        await AwaitAssertAsync(async () => Assert.Empty(await sender.GetPendingWorkAsync(AskCancellation())),
            cancellationToken: TestCancellation);
    }

    [Theory]
    [InlineData("delivered")]
    [InlineData("notDelivered")]
    public async Task A_wrong_signal_outcome_type_is_refused_before_any_write(string argument)
    {
        var command = new StopStep("wrong-target", WrongOutcome: argument);
        var scenarioError = Assert.Throws<InvalidOperationException>(() => DeciderScenario.For(SignalSender()).When(command));
        Assert.Contains($"{argument}: requires a case of outcome type", scenarioError.Message);
        Assert.Contains(nameof(StopOutcome), scenarioError.Message);
        Assert.DoesNotContain("command protocol", scenarioError.ToString());
        var client = DurableEntityRef<StopStep, Checking, Checking>("wrong-origin");
        var route = WorkTargetRoute.Get(Sys, false, "step-sender");
        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            route.Ask("wrong-origin", command, null, AskCancellation()));
        Assert.Contains($"{argument}: requires a case of outcome type", failure.Message);
        Assert.Contains(nameof(StopOutcome), failure.Message);
        Assert.DoesNotContain("command protocol", failure.ToString());
        Assert.Equal(0, (await client.GetStateAsync(AskCancellation())).SequenceNr);
        Assert.Equal(WorkflowRunState.NotStarted, (await Run("wrong-target").GetStatusAsync(AskCancellation())).State);
    }

    [Fact]
    public async Task The_host_and_scenario_report_the_same_definition_errors_together()
    {
        StepWorkflow<CheckStep, CheckSignal, CheckAnswer, CheckOutcome> invalid =
            new(new WorkflowName("invalid-step"),
                steps: s => s.Step<Checking>(enterAll: step => new WorkItem[]
                    {
                        Work.Issue(new CheckEffect(step.Count)),
                        Work.Issue(new OtherCheckEffect()),
                    })
                    .Step<Pausing>(),
                effects: e => e.Effect((EffectContext context, StepCheckService service, CheckEffect effect) =>
                        service.Check(effect, context.Delivery, context.Token), answer: (_, passed) => new Checked(passed)));

        using var services = new ServiceCollection().BuildServiceProvider();
        var scenario = Assert.Throws<InvalidOperationException>(() => StepScenario.For(invalid, services));
        Assert.Contains("Step<Checking> issues OtherCheckEffect", scenario.Message);
        Assert.Contains("needs Answer<Checked>", scenario.Message);
        Assert.Contains("needs Signal<AdjustCheck>", scenario.Message);
        Assert.Contains("Step<Pausing> is unreachable", scenario.Message);
        Assert.Contains("Step<Checking> has no way out", scenario.Message);
        Assert.Contains("requires service", scenario.Message);

        using var host = new HostBuilder().ConfigureServices(services => services.AddAkka("invalid-step", akka =>
            akka.WithCustomSerializer(StepCheckSerializer.CreateSerializerDetails).WithStepWorkflow(invalid))).Build();
        var startup = await Assert.ThrowsAnyAsync<Exception>(() => host.StartAsync(AskCancellation()));
        Assert.Contains(scenario.Message, startup.ToString());
    }

    [Fact]
    public async Task A_new_host_recovers_the_work_record_issued_by_the_old_host()
    {
        var directory = Directory.CreateTempSubdirectory("step-recovery-");
        var journal = Path.Combine(directory.FullName, "journal.db");
        var id = new WorkflowId("stored-entry");
        var first = new StepCheckService();
        var second = new StepCheckService();
        var original = Definition();
        var updated = Definition(step => Work.Issue(new CheckEffect(step.Count + 100)));

        try
        {
            WorkDelivery delivery;
            using (var firstHost = await StartRecoveryHost(journal, original, first))
            {
                await original.Ref(firstHost.Services.GetRequiredService<ActorSystem>(), id).Start(new Checking(7), AskCancellation());
                var request = await first.Requests.Reader.ReadAsync(AskCancellation());
                Assert.Equal(new CheckEffect(7), request.Effect);
                delivery = request.Delivery;
                await firstHost.StopAsync(AskCancellation());
            }
            using (var secondHost = await StartRecoveryHost(journal, updated, second))
            {
                var run = updated.Ref(secondHost.Services.GetRequiredService<ActorSystem>(), id);
                Assert.Equal(new Checking(7), (await run.GetStatusAsync(AskCancellation())).Step!.Value);
                var recovered = await second.Requests.Reader.ReadAsync(AskCancellation());
                Assert.Equal(new CheckEffect(7), recovered.Effect);
                Assert.Equal(delivery.Id, recovered.Delivery.Id);
                Assert.Equal(delivery.Attempt + 1, recovered.Delivery.Attempt);
                recovered.Complete.SetResult(true);
                var outcome = run.WaitForOutcome(AskCancellation());
                await run.Signal(new CancelCheck(), cancellationToken: AskCancellation());
                Assert.Equal(-1, Assert.IsType<CheckedRun>((await outcome).Value).Count);
                await secondHost.StopAsync(AskCancellation());
            }
        }
        finally
        {
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task An_ignored_answer_does_not_run_the_work_again_after_host_restart()
    {
        var directory = Directory.CreateTempSubdirectory("step-recovery-");
        var journal = Path.Combine(directory.FullName, "journal.db");
        var id = new WorkflowId("ignored-answer");
        var first = new StepCheckService();
        var second = new StepCheckService();

        try
        {
            using (var firstHost = await StartRecoveryHost(journal, Workflow, first))
            {
                var system = firstHost.Services.GetRequiredService<ActorSystem>();
                await Workflow.Ref(system, id).Start(new Checking(17), AskCancellation());
                var request = await first.Requests.Reader.ReadAsync(AskCancellation());
                request.Complete.SetResult(true);
                await AwaitAssertAsync(async () =>
                    Assert.Empty((await AskRun<PendingWorkReply>(id.Value, GetPendingWork.Instance, system)).Groups),
                    cancellationToken: TestCancellation);
                Assert.Equal(1, first.Calls);
                await firstHost.StopAsync(AskCancellation());
            }

            using (var secondHost = await StartRecoveryHost(journal, Workflow, second))
            {
                var system = secondHost.Services.GetRequiredService<ActorSystem>();
                var run = Workflow.Ref(system, id);
                Assert.Equal(new Checking(17), (await run.GetStatusAsync(AskCancellation())).Step!.Value);
                // The pending-work reply comes after recovery has decided which work to retry.
                Assert.Empty((await AskRun<PendingWorkReply>(id.Value, GetPendingWork.Instance, system)).Groups);
                await secondHost.StopAsync(AskCancellation());
                Assert.Equal(0, second.Calls);
            }
        }
        finally
        {
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            directory.Delete(recursive: true);
        }
    }

    private async Task<IHost> StartRecoveryHost(string journal,
        StepWorkflow<CheckStep, CheckSignal, CheckAnswer, CheckOutcome> definition, StepCheckService service)
    {
        var host = new HostBuilder().ConfigureServices(services =>
        {
            services.AddSingleton(service);
            services.AddAkka("step-recovery", akka => akka
                .WithSqlPersistence(connectionString: $"Data Source={journal}", providerName: ProviderName.SQLiteMS)
                .WithDurableEntityReminders()
                .WithCustomSerializer(StepCheckSerializer.CreateSerializerDetails)
                .WithStepWorkflow(definition, options: EntityOptions.Default with { WorkTimeout = TimeSpan.FromSeconds(1) }));
        }).Build();
        await host.StartAsync(AskCancellation());
        return host;
    }

    private StepWorkflowRunRef<CheckStep, CheckSignal, CheckOutcome> Run(string id) => Workflow.Ref(Sys, new(id));

    private async Task<(StepRunView View, long SequenceNr)> ReadRun(string id)
    {
        var reply = await AskRun<EntityStateReply>(id, GetEntityState.Instance);
        var view = Assert.IsType<StepRunView>(reply.State);
        return (view, reply.SequenceNr);
    }

    private static void AssertSameRun((StepRunView View, long SequenceNr) expected, (StepRunView View, long SequenceNr) actual)
    {
        Assert.Equal(expected.SequenceNr, actual.SequenceNr);
        Assert.Equal(expected.View with { PendingWork = [] }, actual.View with { PendingWork = [] });
        Assert.Equal(expected.View.PendingWork.AsEnumerable(), actual.View.PendingWork.AsEnumerable());
    }

    private Task<T> AskRun<T>(string id, object message, ActorSystem? system = null) =>
        WorkTargetRoute.Get(system ?? Sys, true, Name.Value).Actor.Ask<T>(new ShardingEnvelope(id, message), AskCancellation());

    private async Task<ScheduledReminder> Wake(string id) => Assert.Single(await Stored(id), r => r.Message is StepWake);

    private Task<IReadOnlyList<ScheduledReminder>> Stored(string id) =>
        _reminders.GetRemindersForEntityAsync(new ReminderEntity(Name.Value, id), ct: AskCancellation());
}

public sealed class StepCheckService
{
    private int _calls;
    public int Calls => Volatile.Read(ref _calls);

    public Channel<(CheckEffect Effect, WorkDelivery Delivery, TaskCompletionSource<bool> Complete)> Requests { get; } =
        Channel.CreateUnbounded<(CheckEffect, WorkDelivery, TaskCompletionSource<bool>)>();

    public async Task<bool> Check(CheckEffect effect, WorkDelivery delivery, CancellationToken cancellation)
    {
        Interlocked.Increment(ref _calls);
        var answer = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        await Requests.Writer.WriteAsync((effect, delivery, answer), cancellation);
        return await answer.Task.WaitAsync(cancellation);
    }
}

public interface IStepCheckProtocol;

[AkkaSerializer<IStepCheckProtocol>("step-check-test", 22741)]
public sealed partial class StepCheckSerializer : Akka.Serialization.V2.AkkaSerializer;

public readonly union CheckStep(Checking, Pausing);
[AkkaSerializable(Manifest = "check-signal-v1")]
public readonly union CheckSignal(Advance, AdjustCheck, CancelCheck, RouteCheck) : IStepCheckProtocol;
public readonly union CheckAnswer(Checked, Unavailable);
public readonly union CheckOutcome(CheckedRun);

[AkkaSerializable(Manifest = "checking-v1")]
public sealed record Checking([property: AkkaField(0)] int Count) : IStepCheckProtocol;

[AkkaSerializable(Manifest = "pausing-v1")]
public sealed record Pausing([property: AkkaField(0)] int Count,
    [property: AkkaField(1)] bool ResumeOnWake = false) : IStepCheckProtocol;

[AkkaSerializable(Manifest = "advance-check-v1")]
public sealed record Advance([property: AkkaField(0)] bool ResumeOnWake = false) : IStepCheckProtocol;

[AkkaSerializable(Manifest = "adjust-check-v1")]
public sealed record AdjustCheck([property: AkkaField(0)] int Amount) : IStepCheckProtocol;

[AkkaSerializable(Manifest = "cancel-check-v1", AllowEmpty = true)]
public sealed record CancelCheck : IStepCheckProtocol;

[AkkaSerializable(Manifest = "route-check-v1")]
public sealed record RouteCheck([property: AkkaField(0)] int Priority) : IStepCheckProtocol;

[AkkaSerializable(Manifest = "checked-v1")]
public sealed record Checked([property: AkkaField(0)] bool Passed) : IStepCheckProtocol;

[AkkaSerializable(Manifest = "check-unavailable-details-v1")]
public sealed record Unavailable(
    [property: AkkaField(0)] string Reason = "",
    [property: AkkaField(1)] string? Error = null) : IStepCheckProtocol;

[AkkaSerializable(Manifest = "checked-run-v1")]
public sealed record CheckedRun([property: AkkaField(0)] int Count, [property: AkkaField(1)] DateTimeOffset At) : IStepCheckProtocol;

[AkkaSerializable(Manifest = "check-effect-v1")]
public sealed record CheckEffect([property: AkkaField(0)] int Count) : IStepCheckProtocol;


public sealed record OtherCheckEffect;

[AkkaSerializable(Manifest = "stop-step-v1")]
public sealed record StopStep([property: AkkaField(0)] string Run, [property: AkkaField(1)] string? WrongOutcome = null,
    [property: AkkaField(2)] SenderWork Kind = SenderWork.Signal) : IStepCheckProtocol;

public enum SenderWork { Signal, Start, StartWithOutcome, SignalViaTestRoute }

[AkkaSerializable(Manifest = "start-step-and-wait-v1")]
public sealed record StartStepAndWait([property: AkkaField(0)] string Run) : IStepCheckProtocol;

public sealed record CheckEnded(int Count);

[AkkaSerializable(Manifest = "stop-signalled-v1", AllowEmpty = true)]
public sealed record StopSignalled : IStepCheckProtocol;

[AkkaSerializable(Manifest = "stop-not-delivered-v1", AllowEmpty = true)]
public sealed record StopNotDelivered : IStepCheckProtocol;

[AkkaSerializable(Manifest = "forward-stop-v1")]
public sealed record ForwardStop([property: AkkaField(0)] string Run) : IStepCheckProtocol;

public readonly union StopOutcome(StopSignalled, StopNotDelivered, CheckEnded);
public readonly union StopAnswer(StopSignalled, StopNotDelivered);

[AkkaSerializable(Manifest = "check-failed-run-v1")]
public sealed record CheckFailedRun(
    [property: AkkaField(0)] string Reason,
    [property: AkkaField(1)] string? Error) : IStepCheckProtocol;
