using System.Threading.Channels;
using Akka.Actor;
using Akka.Durable.TestKit;
using Akka.Hosting;
using Akka.Reminders;
using Akka.Reminders.Storage;
using Akka.Serialization.V2;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class StepWakeBehaviorSpecs(ITestOutputHelper output) : DurableStepWorkflowTestKit(output)
{
    private readonly SwitchableReminderStorage _store = new();
    private readonly StepCheckService _service = new();
    private readonly Channel<DateTimeOffset> _wakes = Channel.CreateUnbounded<DateTimeOffset>();
    private StepWorkflow<TimedStep, NoMessage, NoMessage, CheckedRun> _absolute = null!;
    private StepWorkflow<TimedStep, CancelCheck, NoMessage, CheckedRun> _relative = null!;
    private StepWorkflow<AnswerStep, NoMessage, Checked, CheckedRun> _afterWork = null!;
    private int _refuseWakes;

    protected override bool VerifyMessageSerialization => true;
    protected override IReminderStorage CreateReminderStorage(ActorSystem system) => _store;
    protected override ReminderSettings ReminderSettings { get; } = new()
    {
        MaxDeliveryAttempts = 3,
        MaxSlippage = TimeSpan.FromMilliseconds(500),
        RetryBackoffBase = TimeSpan.FromMilliseconds(100),
        MaxRetryBackoff = TimeSpan.FromMilliseconds(100),
        DefaultMaxDeliveryWindow = TimeSpan.FromMinutes(30),
    };

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services)
    {
        base.ConfigureTestServices(context, services);
        services.AddSingleton(_service);
    }

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider)
    {
        _absolute = new(new WorkflowName("absolute-wake"),
            steps => steps.Step<TimedStep>(wakeAt: step => step.Due, on: rules => rules.Wake(OnWake)));
        _relative = new(new WorkflowName("relative-wake"),
            steps => steps.Step<TimedStep>(wait: step => step.Duration, on: rules => rules.Signal<CancelCheck>((_, _, ctx) => ctx.Finish(new CheckedRun(-1, ctx.UtcNow)))
                .Wake(OnWake)));
        _afterWork = new(new WorkflowName("wake-after-work"), steps => steps
            .Step<Checking>(enter: step => Work.Issue(new CheckEffect(step.Count)), on: rules => rules
                .Answer<Checked>((step, _, ctx) => ctx.Go(new TimedStep(
                    DateTimeOffset.UnixEpoch.AddMinutes(step.Count), TimeSpan.Zero))))
            .Step<TimedStep>(wakeAt: step => step.Due,
                on: rules => rules.Wake((_, ctx) => ctx.Finish(new CheckedRun(1, ctx.UtcNow)))),
            effects: effects => effects.Effect(
                (EffectContext context, StepCheckService service, CheckEffect effect) => service.Check(effect, context.Delivery, context.Token),
                answer: (_, passed) => new Checked(passed),
                retry: Retry.UntilAcknowledged(TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1))));
        builder.WithCustomSerializer(StepCheckSerializer.CreateSerializerDetails)
            .WithStepWorkflow(_absolute).WithStepWorkflow(_relative).WithStepWorkflow(_afterWork);
    }

    private StepDecision OnWake(TimedStep step, StepContext ctx)
    {
        if (_refuseWakes > 0)
        {
            _refuseWakes--;
            throw new InvalidOperationException("Wake is temporarily unavailable.");
        }
        _wakes.Writer.TryWrite(ctx.UtcNow);
        return step.Ignore ? ctx.Ignore() : ctx.Finish(new CheckedRun(1, ctx.UtcNow));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(100)]
    public async Task A_step_wait_is_handled_after_more_refusals_than_the_configured_limit(int milliseconds)
    {
        const string id = "retry-wait";
        var refused = ReminderSettings.MaxDeliveryAttempts + 1;
        _refuseWakes = refused;
        var run = _relative.Ref(Sys, new WorkflowId(id));
        var duration = TimeSpan.FromMilliseconds(milliseconds);
        await run.Start(new TimedStep(UtcNow + duration, duration), AskCancellation());

        Assert.Equal(new CheckedRun(1, UtcNow), await run.WaitForOutcome(AskCancellation()));
        Assert.Equal(refused + 1, _store.Deliveries(id));
        await AwaitAssertAsync(async () => Assert.Empty(await Stored(_relative.Name, id)), cancellationToken: TestCancellation);
    }

    [Fact]
    public async Task Absolute_wake_uses_the_stored_date_and_recovers_the_same_due_time()
    {
        const string id = "future";
        var run = _absolute.Ref(Sys, new WorkflowId(id));
        var due = UtcNow.AddHours(1);
        var entry = new TimedStep(due, TimeSpan.Zero);
        var scenario = StepScenario.For(_absolute).WhenStarted(entry);
        Assert.Equal(due, scenario.WakeAt);
        Assert.Null(scenario.Wait);
        Assert.Equal(TimeSpan.Zero, StepScenario.For(_relative).WhenStarted(entry).Wait);

        await run.Start(entry, AskCancellation());
        var reminder = Assert.Single(await Stored(_absolute.Name, id));
        Assert.Equal(due, reminder.DueTimeUtc);
        Assert.Equal(due, (await run.GetStatusAsync(AskCancellation())).NextWake);

        await Stop(_absolute.Name, id);
        AdvanceClockTo(due.AddMinutes(-10));

        Assert.Equal(due, (await run.WaitForStatusAsync(_ => true, AskCancellation())).State.NextWake);
        Assert.Equal(1, _store.Writes(id));
        DeliverReminder(reminder);
        Assert.Equal(new CheckedRun(1, due), await run.WaitForOutcome(AskCancellation()));
    }

    [Fact]
    public async Task An_absolute_wake_in_the_past_is_due_now_and_recovery_does_not_repeat_an_ignored_wake()
    {
        const string id = "past";
        var run = _absolute.Ref(Sys, new WorkflowId(id));
        var due = UtcNow.AddHours(-1);
        DateTimeOffset? storedDue = null;
        _store.Writing = reminder => storedDue = reminder.DueTimeUtc;

        await run.Start(new TimedStep(due, TimeSpan.Zero, Ignore: true), AskCancellation());
        Assert.Equal(UtcNow, await _wakes.Reader.ReadAsync(AskCancellation()));
        Assert.Equal(UtcNow, storedDue);
        Assert.Equal(1, _store.Writes(id));
        Assert.Equal(1, _store.Deliveries(id));
        await AwaitAssertAsync(async () => Assert.Empty(await Stored(_absolute.Name, id)),
            cancellationToken: TestCancellation);
        await Stop(_absolute.Name, id);

        var recovered = (await run.WaitForStatusAsync(_ => true, AskCancellation())).State;
        Assert.Null(recovered.NextWake);
        Assert.Equal(WorkflowRunState.Running, recovered.State);
        Assert.False(_wakes.Reader.TryRead(out _));
        Assert.Equal(1, _store.Deliveries(id));
    }

    [Fact]
    public async Task A_refused_wake_keeps_its_due_time_in_the_status_after_a_restart()
    {
        const string id = "refused-restart";
        _refuseWakes = int.MaxValue;
        var run = _absolute.Ref(Sys, new WorkflowId(id));
        var due = UtcNow;
        await run.Start(new TimedStep(due, TimeSpan.Zero), AskCancellation());
        await AwaitAssertAsync(async () => Assert.Contains(await Stored(_absolute.Name, id), reminder => reminder.AttemptCount > 0),
            cancellationToken: TestCancellation);
        Assert.Equal(due, (await run.GetStatusAsync(AskCancellation())).NextWake);
        await Stop(_absolute.Name, id);

        Assert.Equal(due, (await run.WaitForStatusAsync(_ => true, AskCancellation())).State.NextWake);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public async Task A_wait_of_zero_or_less_is_stored_and_recovery_does_not_repeat_an_ignored_wake(int milliseconds)
    {
        const string id = "zero";
        var run = _relative.Ref(Sys, new WorkflowId(id));
        await run.Start(new TimedStep(UtcNow, TimeSpan.FromMilliseconds(milliseconds), Ignore: true), AskCancellation());

        Assert.Equal(UtcNow, await _wakes.Reader.ReadAsync(AskCancellation()));
        Assert.Equal(1, _store.Writes(id));
        await AwaitAssertAsync(async () => Assert.Empty(await Stored(_relative.Name, id)), cancellationToken: TestCancellation);
        await Stop(_relative.Name, id);

        var recovered = (await run.WaitForStatusAsync(_ => true, AskCancellation())).State;
        Assert.Equal(WorkflowRunState.Running, recovered.State);
        Assert.Null(recovered.NextWake);
        Assert.False(_wakes.Reader.TryRead(out _));
        Assert.Equal(1, _store.Deliveries(id));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_answer_retried_after_reminder_failure_keeps_its_absolute_wake_time(bool restart)
    {
        const string id = "answer-to-wake";
        var ct = AskCancellation();
        var run = _afterWork.Ref(Sys, new WorkflowId(id));
        var due = UtcNow.AddHours(1);
        var minutes = (int)(due - DateTimeOffset.UnixEpoch).TotalMinutes;
        due = DateTimeOffset.UnixEpoch.AddMinutes(minutes);
        await run.Start(new Checking(minutes), ct);
        var request = await _service.Requests.Reader.ReadAsync(ct);
        _store.Failing = true;
        request.Complete.SetResult(true);
        await AwaitAssertAsync(() => Assert.True(_store.FailedWrites > 0), cancellationToken: TestCancellation);

        var status = await run.GetStatusAsync(ct);
        Assert.IsType<Checking>(status.Step.Value);
        Assert.Null(status.NextWake);
        Assert.Single(status.PendingWork);
        Assert.DoesNotContain(await Stored(_afterWork.Name, id), reminder => reminder.Message is StepWake);

        if (restart)
            await Stop(_afterWork.Name, id);
        AdvanceClockTo(UtcNow.AddMinutes(10));
        _store.Failing = false;
        if (restart)
        {
            Assert.IsType<Checking>((await run.WaitForStatusAsync(_ => true, ct)).State.Step.Value);
            var backstop = Assert.Single(await Stored(_afterWork.Name, id), reminder => reminder.Message is WorkWake);
            DeliverReminder(backstop);
            var redelivery = await _service.Requests.Reader.ReadAsync(ct);
            Assert.Equal(request.Delivery with { Attempt = 2 }, redelivery.Delivery);
            redelivery.Complete.SetResult(true);
        }

        var moved = await run.WaitForStatusAsync(status => status.Step.Value is TimedStep, ct);
        Assert.Empty(moved.State.PendingWork);
        Assert.Equal(due, moved.State.NextWake);
        var wake = Assert.Single(await Stored(_afterWork.Name, id), reminder => reminder.Message is StepWake);
        Assert.Equal(due, wake.DueTimeUtc);
        Assert.Equal(restart ? 2 : 1, _service.Calls);
        DeliverReminder(wake);
        Assert.Equal(new CheckedRun(1, due), await run.WaitForOutcome(ct));
    }

    private Task<IReadOnlyList<ScheduledReminder>> Stored(WorkflowName name, string id) =>
        _store.GetRemindersForEntityAsync(new ReminderEntity(name.Value, id), ct: AskCancellation());

    private Task<IActorRef> Actor(WorkflowName name, string id) =>
        Sys.ActorSelection($"/user/durable-{name.Value}/{id}/entity").ResolveOne(TimeSpan.FromSeconds(5), AskCancellation());

    private async Task Stop(WorkflowName name, string id)
    {
        var actor = await Actor(name, id);
        Watch(actor);
        actor.Tell(PoisonPill.Instance);
        await ExpectTerminatedAsync(actor, cancellationToken: AskCancellation());
    }
}

public readonly union AnswerStep(Checking, TimedStep);

[AkkaSerializable(Manifest = "timed-step-v2")]
public sealed record TimedStep([property: AkkaField(0)] DateTimeOffset Due,
    [property: AkkaField(1)] TimeSpan Duration, [property: AkkaField(2)] bool Ignore = false) : IStepCheckProtocol;
