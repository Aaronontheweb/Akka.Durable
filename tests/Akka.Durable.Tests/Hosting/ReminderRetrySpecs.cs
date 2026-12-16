using Akka.Actor;
using Akka.Cluster.Hosting;
using Akka.Durable.Tests.Fixtures;
using Akka.Event;
using Akka.Reminders;
using Akka.Reminders.Storage;
using Akka.Serialization.V2;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

[AkkaSerializable(Manifest = "counter-wake-mail-sent-v1")]
public sealed record WakeMailSent([property: AkkaField(0)] TimeSpan Delay) : ICounterProtocol;

public sealed class ReminderRetrySpecs(ITestOutputHelper output) : CounterHostingSpec(output)
{
    private int _initializations;

    protected override ShardedHosting? Sharding => null;

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services)
    {
        base.ConfigureTestServices(context, services);
        services.AddScoped<UnavailableMailer>();
    }

    // The reminder's command issues work. Its continuation receives the time to wait and rearms the same key.
    protected override EntityDefinition<CounterState, CounterCommand, CounterEvent> Definition => Counter.CreateDefinition(effects: effects => effects
        .Effect((EffectContext context, UnavailableMailer mailer, Noop _) => mailer.Send(context.Token),
            answer: (_, delay) => new WakeMailSent(delay))) with
    {
        InitialState = id =>
        {
            Interlocked.Increment(ref _initializations);
            return Counter.Definition.InitialState(id);
        },
        Decide = (state, command, ctx) => command switch
        {
            RemindLater c => ctx.None().Schedule("reminder", c.Delay, new Noop()),
            Noop => ctx.Then(Work.Issue(new Noop())),
            _ => Counter.Decide(state, command, ctx)
        },
        OnOutcome = (state, outcome, ctx) => outcome is WakeMailSent sent
            ? ctx.Schedule("reminder", sent.Delay, new Noop())
            : Counter.OnOutcome(state, outcome, ctx),
    };

    [Fact]
    public async Task Re_arming_the_same_key_survives_the_old_delivery_ack_without_restarting_the_entity()
    {
        var counter = DurableCounterRef("retry");
        await counter.Ask(new Increment(5), AskCancellation());
        Assert.Equal(1, Volatile.Read(ref _initializations));
        var started = DateTimeOffset.UtcNow;

        counter.Tell(new RemindLater(TimeSpan.FromMilliseconds(100)));
        var client = Sys.ReminderClient().CreateClient(Counter.TypeName.Value, "retry");
        await AwaitAssertAsync(async () =>
        {
            var listed = await client.ListRemindersAsync(TestCancellation);
            Assert.Equal(FetchRemindersResponseCode.Success, listed.ResponseCode);
            var replacement = Assert.Single(listed.Reminders);
            Assert.Equal(new ReminderKey("reminder"), replacement.Key);
            Assert.IsType<Noop>(Assert.IsType<CounterCommand>(replacement.Message).Value);
            Assert.InRange(replacement.DueTimeUtc, started.AddHours(1), DateTimeOffset.UtcNow.AddHours(1));
        }, cancellationToken: TestCancellation);

        var snapshot = await counter.GetStateAsync(AskCancellation());
        Assert.Equal(new CounterState(5, false), snapshot.State);
        Assert.Empty(await PendingWork<CounterCommand>("retry")); // the mail was answered, and the answer journaled
        Assert.Equal(1, Volatile.Read(ref _initializations));
        Assert.Equal(["mail", "disposed"], Recorder.Entries);
    }

    private sealed class UnavailableMailer(ScopedRecorder recorder)
    {
        public async Task<TimeSpan> Send(CancellationToken cancellationToken)
        {
            await recorder.RecordAsync("mail", cancellationToken);
            return TimeSpan.FromHours(1);
        }
    }
}

public sealed class OneOffReminderSpecs(ITestOutputHelper output) : CounterHostingSpec(output)
{
    private const string Key = "one-off";
    private readonly RecordingReminderStorage _store = new();
    private int _refusals;
    private int _remainingRefusals;
    private int _decisions;

    protected override ShardedHosting? Sharding => null;
    protected override IReminderStorage CreateReminderStorage(ActorSystem system) => _store;
    protected override ReminderSettings ReminderSettings { get; } = new()
    {
        MaxDeliveryAttempts = 3,
        MaxSlippage = TimeSpan.FromMilliseconds(50),
        RetryBackoffBase = TimeSpan.FromMilliseconds(100),
        MaxRetryBackoff = TimeSpan.FromMilliseconds(100),
    };

    protected override EntityDefinition<CounterState, CounterCommand, CounterEvent> Definition => Counter.Definition with
    {
        Decide = (state, command, ctx) => command.Value switch
        {
            Increment { By: -1 } request => ctx.Schedule(Key, TimeSpan.Zero, new Increment(10)).Reply(request, new Accepted()),
            Increment { By: -2 } request => ctx.Schedule(Key, TimeSpan.FromHours(1), new Increment(10)).Reply(request, new Accepted()),
            Increment { By: -3 } request => ctx.None().UnstashAll().Reply(request, new Accepted()),
            Increment { By: 10 } => DecideTimer(state, ctx),
            _ => Counter.Decide(state, command, ctx),
        },
    };

    private Decision<CounterCommand, CounterEvent> DecideTimer(CounterState state,
        DecisionContext<CounterState, CounterCommand, CounterEvent> ctx)
    {
        Interlocked.Increment(ref _decisions);
        if (_remainingRefusals-- > 0)
        {
            Interlocked.Increment(ref _refusals);
            return ctx.Unhandled();
        }

        return state.Locked ? ctx.Stash() : ctx.Persist(new Incremented(10));
    }

    [Fact]
    public async Task A_one_off_timer_is_handled_after_the_limit_and_logs_every_tenth_refusal()
    {
        const string id = "refused-timer";
        _remainingRefusals = 21;
        var logs = CreateTestProbe();
        Sys.EventStream.Subscribe(logs.Ref, typeof(Error));
        var entity = DurableCounterRef(id);
        await entity.Ask(new Increment(-1), AskCancellation());

        foreach (var attempt in new[] { 10, 20 })
        {
            var log = await logs.ExpectMsgAsync<Error>(cancellationToken: AskCancellation());
            var message = log.Message.ToString();
            Assert.Contains($"Entity [{Counter.TypeName.Value}/{id}] refused reminder [{Key}] on attempt {attempt}", message);
            Assert.Contains("Entity decider returned NotHandled for reminder payload", message);
            Assert.Contains("The next try is at", message);
        }

        await entity.WaitForStateAsync(state => state.Count == 10, AskCancellation());
        Assert.Equal(21, Volatile.Read(ref _refusals));
        Assert.True(_refusals > ReminderSettings.MaxDeliveryAttempts);
        await AwaitAssertAsync(() => Assert.Single(_store.Acks, ack => ack.Key.Name == Key), cancellationToken: TestCancellation);
        await logs.ExpectNoMsgAsync(NoMsgWindow, TestCancellation);
    }

    [Fact]
    public async Task A_stashed_occurrence_is_decided_once_per_release_and_can_be_stashed_again()
    {
        const string id = "stashed-timer";
        var entity = DurableCounterRef(id);
        await entity.Ask(new LockCounter(), AskCancellation());
        await entity.Ask(new Increment(-2), AskCancellation());
        var reminder = Assert.Single(await _store.GetRemindersForEntityAsync(new ReminderEntity(Counter.TypeName.Value, id),
            ct: AskCancellation()));
        var otherOccurrence = reminder with { OccurrenceDueTimeUtc = reminder.DueTimeUtc.AddMinutes(1) };

        for (var release = 1; release <= 2; release++)
        {
            for (var delivery = 0; delivery < 4; delivery++)
            {
                reminder.Deliver(Sys);
                otherOccurrence.Deliver(Sys);
            }

            await entity.Ask(new Increment(-3), AskCancellation());
            Assert.Equal(0, await CountOf(entity));
            Assert.Equal(2 * (release + 1), Volatile.Read(ref _decisions));
            Assert.Empty(_store.Acks);
        }

        await entity.Ask(new UnlockCounter(), AskCancellation());
        Assert.Equal(20, await CountOf(entity));
        Assert.Equal(8, Volatile.Read(ref _decisions));
        await AwaitAssertAsync(() => Assert.Equal(2, _store.Acks.Count), cancellationToken: TestCancellation);
    }
}
