using System.Collections.Concurrent;
using Akka.Actor;
using Akka.Durable.TestKit;
using Akka.Hosting;
using Akka.Reminders;
using Akka.Reminders.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class StepWorkRecoverySpecs(ITestOutputHelper output) : DurableStepWorkflowTestKit(output)
{
    private const int Refused = -2;

    private readonly SwitchableReminderStorage _store = new();
    private readonly StepCheckService _service = new();
    private StepWorkflow<CheckStep, NoMessage, CheckAnswer, CheckedRun> _pair = null!;
    private StepWorkflow<Checking, NoMessage, CheckAnswer, CheckedRun> _retried = null!;
    private StepWorkflow<CheckStep, NoMessage, CheckAnswer, CheckFailedRun> _counted = null!;
    private readonly ConcurrentQueue<(int Count, string Reason)> _decisions = new();

    protected override IReminderStorage CreateReminderStorage(ActorSystem system) => _store;

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services)
    {
        base.ConfigureTestServices(context, services);
        services.AddSingleton(_service);
    }

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider)
    {
        // Two items give up in one step. The first answer moves the run, so the second must not be decided.
        _pair = new(new WorkflowName("pair"), steps => steps
            .Step<Checking>(
                enterAll: step => [Work.Issue(new CheckEffect(step.Count)), Work.Issue(new CheckEffect(step.Count))],
                wait: _ => TimeSpan.FromHours(5),
                on: rules => rules.Wake((_, ctx) => ctx.Finish(new CheckedRun(0, ctx.UtcNow)))
                    .Answer<Unavailable>((_, _, ctx) => ctx.Go(new Pausing(1))).IgnoreAnswer<Checked>())
            .Step<Pausing>(
                enter: step => Work.Issue(new CheckEffect(step.Count)),
                wait: _ => TimeSpan.FromHours(1),
                on: rules => rules.Wake((_, ctx) => ctx.Finish(new CheckedRun(1, ctx.UtcNow)))
                    .Answer<Unavailable>((_, _, ctx) => ctx.Go(new Pausing(99))).IgnoreAnswer<Checked>()),
            effects: effects => effects.Effect(
                (EffectContext context, StepCheckService service, CheckEffect effect) => service.Check(effect, context.Delivery, context.Token),
                answer: (_, passed) => new Checked(passed),
                gaveUp: (_, failure) => new Unavailable(failure.Reason.ToString(), failure.Error),
                retry: Retry.Once, guard: (_, effect) => effect.Count != Refused));
        _retried = new(new WorkflowName("retried"), steps => steps
            .Step<Checking>(enter: step => Work.Issue(new CheckEffect(step.Count)), on: rules => rules
                .Answer<Checked>((_, _, ctx) => ctx.Finish(new CheckedRun(1, ctx.UtcNow))).IgnoreAnswer<Unavailable>()),
            effects: effects => effects.Effect(
                (EffectContext context, StepCheckService service, CheckEffect effect) => service.Check(effect, context.Delivery, context.Token),
                answer: (_, passed) => new Checked(passed),
                retry: Retry.UntilAcknowledged(TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1))));
        // Three refused items, each counted on the step they belong to.
        _counted = new(new WorkflowName("counted"), steps => steps
            .Step<Checking>(enter: step => Work.Issue(new CheckEffect(step.Count)), on: rules => rules
                .Answer<Checked>((_, _, ctx) => ctx.Go(new Pausing(0))).IgnoreAnswer<Unavailable>())
            .Step<Pausing>(
                enterAll: _ => [Work.Issue(new CheckEffect(Refused)), Work.Issue(new CheckEffect(Refused)), Work.Issue(new CheckEffect(Refused))],
                final: true, on: rules => rules.IgnoreAnswer<Checked>().Answer<Unavailable>((step, answer, ctx) =>
                {
                    _decisions.Enqueue((step.Count, answer.Reason));
                    return ctx.Stay(step with { Count = step.Count + 1 });
                })),
            effects: effects => effects.Effect(
                (EffectContext context, StepCheckService service, CheckEffect effect) => service.Check(effect, context.Delivery, context.Token),
                answer: (_, passed) => new Checked(passed),
                gaveUp: (_, failure) => new Unavailable(failure.Reason.ToString(), failure.Error),
                retry: Retry.Once, guard: (_, effect) => effect.Count != Refused));
        builder.WithCustomSerializer(StepCheckSerializer.CreateSerializerDetails)
            .WithStepWorkflow(_pair).WithStepWorkflow(_retried).WithStepWorkflow(_counted);
    }

    [Fact]
    public async Task Two_refused_items_move_the_run_once()
    {
        const string id = "refused";
        var run = _pair.Ref(Sys, new WorkflowId(id));
        Assert.IsType<Started>((await run.Start(new Checking(Refused), AskCancellation())).Value);

        await AssertMovedOnce(run, id);
        Assert.Equal(1, _service.Calls);
    }

    [Fact]
    public async Task Two_items_with_no_tries_left_at_recovery_move_the_run_once_and_cancel_its_old_wake()
    {
        const string id = "recovered";
        var run = _pair.Ref(Sys, new WorkflowId(id));
        await run.Start(new Checking(7), AskCancellation());
        await _service.Requests.Reader.ReadAsync(AskCancellation());
        await _service.Requests.Reader.ReadAsync(AskCancellation());
        var actor = await Watched(_pair.Name, id);
        actor.Tell(PoisonPill.Instance);
        await ExpectTerminatedAsync(actor, cancellationToken: AskCancellation());

        await AssertMovedOnce(run, id);
        Assert.Equal(3, _service.Calls);
    }

    [Fact]
    public async Task A_refused_attempt_record_is_written_again_at_the_next_wake()
    {
        const string id = "attempt";
        var ct = AskCancellation();
        var run = _retried.Ref(Sys, new WorkflowId(id));
        await run.Start(new Checking(1), ct);
        var first = await _service.Requests.Reader.ReadAsync(ct);
        first.Complete.SetException(new InvalidOperationException("The service is down."));
        await run.WaitForStatusAsync(status => status.PendingWork.Any(work => work.NextTry is not null), ct);

        await WithJournalWrite(write => write.Reject(), () =>
            EventFilter.Error(contains: "could not commit the decision").ExpectOneAsync(async () =>
                DeliverReminder(await WorkWakeOf(id)), ct));
        Assert.Equal(1, _service.Calls);

        DeliverReminder(await WorkWakeOf(id));
        var second = await _service.Requests.Reader.ReadAsync(ct);
        Assert.Equal(first.Delivery with { Attempt = 2 }, second.Delivery);
        second.Complete.SetResult(true);
        Assert.Equal(1, (await run.WaitForOutcome(ct)).Count);
    }

    [Fact]
    public async Task A_rejected_decision_on_one_refused_item_does_not_decide_another_twice()
    {
        const string id = "rejected";
        var ct = AskCancellation();
        var run = _counted.Ref(Sys, new WorkflowId(id));
        await run.Start(new Checking(1), ct);
        var request = await _service.Requests.Reader.ReadAsync(ct);
        var rejections = 0;
        await WithJournalWrite(
            write => write.RejectIf(entry => entry.Payload is StepMoved { Step: Pausing { Count: 1 } } && Interlocked.Increment(ref rejections) == 1),
            async () =>
            {
                request.Complete.SetResult(true);
                await run.WaitForStatusAsync(status => status.Step.Value is Pausing && status.PendingWork.IsEmpty, ct);
            });

        Assert.True(rejections > 1);
        Assert.Equal(new Pausing(3), (await run.GetStatusAsync(ct)).Step.Value);
        // The rejected decision is made again after the other two. No other decision is repeated.
        Assert.Equal([0, 0, 1, 2], _decisions.Select(decision => decision.Count));
    }

    [Fact]
    public async Task A_requested_stop_waits_for_every_refused_item()
    {
        const string id = "stopped";
        var ct = AskCancellation();
        var run = _counted.Ref(Sys, new WorkflowId(id));
        await run.Start(new Checking(1), ct);
        var request = await _service.Requests.Reader.ReadAsync(ct);
        var actor = await Watched(_counted.Name, id);
        actor.Tell(StopEntity.Instance);
        // The stop is stashed or handled before this read is answered.
        await run.GetStatusAsync(ct);
        request.Complete.SetResult(true);
        await ExpectTerminatedAsync(actor, cancellationToken: ct);

        var recovered = (await run.WaitForStatusAsync(_ => true, ct)).State;
        Assert.Equal(new Pausing(3), recovered.Step.Value);
        Assert.Empty(recovered.PendingWork);
        Assert.All(_decisions, decision => Assert.Equal(nameof(WorkGiveUpReason.GuardRejected), decision.Reason));
    }

    private async Task<IActorRef> Watched(WorkflowName name, string id)
    {
        var actor = await Sys.ActorSelection($"/user/durable-{name.Value}/{id}/entity")
            .ResolveOne(TimeSpan.FromSeconds(5), AskCancellation());
        Watch(actor);
        return actor;
    }

    private async Task AssertMovedOnce(StepWorkflowRunRef<CheckStep, NoMessage, CheckedRun> run, string id)
    {
        await run.WaitForStatusAsync(status => status.Step.Value is Pausing, AskCancellation());
        var request = await _service.Requests.Reader.ReadAsync(AskCancellation());
        Assert.Equal(new CheckEffect(1), request.Effect);
        var status = await run.GetStatusAsync(AskCancellation());
        Assert.Equal(new Pausing(1), status.Step.Value);
        Assert.Equal(new CheckEffect(1), Assert.Single(status.PendingWork).Effect);
        var wake = Assert.Single(await Stored(_pair.Name, id), reminder => reminder.Message is StepWake);
        Assert.Equal(status.NextWake, wake.DueTimeUtc);
        Assert.False(_service.Requests.Reader.TryRead(out _));
    }

    private async Task<ScheduledReminder> WorkWakeOf(string id) =>
        Assert.Single(await Stored(_retried.Name, id), reminder => reminder.Message is WorkWake);

    private Task<IReadOnlyList<ScheduledReminder>> Stored(WorkflowName name, string id) =>
        _store.GetRemindersForEntityAsync(new ReminderEntity(name.Value, id), ct: AskCancellation());
}
