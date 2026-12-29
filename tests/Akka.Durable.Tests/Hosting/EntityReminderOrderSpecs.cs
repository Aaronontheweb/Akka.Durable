using Akka.Actor;
using Akka.Durable.Tests.Fixtures;
using Akka.Reminders;
using Akka.Reminders.Storage;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class EntityReminderOrderSpecs(ITestOutputHelper output) : CounterHostingSpec(output)
{
    private readonly SwitchableReminderStorage _store = new();
    private const string Key = "ordered-timer";

    protected override ShardedHosting? Sharding => null;

    protected override IReminderStorage CreateReminderStorage(ActorSystem system) => _store;

    protected override EntityDefinition<CounterState, CounterCommand, CounterEvent> Definition => Counter.Definition with
    {
        Decide = (state, command, ctx) => command.Value switch
        {
            Increment { By: -1 } request => ctx.Persist(new Incremented(1))
                .Schedule(Key, TimeSpan.FromHours(1), new Increment(10)).Reply(request, new Accepted()),
            Increment { By: -2 } request => ctx.Persist(new Incremented(2))
                .CancelTimer(Key).Reply(request, new Accepted()),
            _ => Counter.Decide(state, command, ctx),
        },
        OnOutcome = (state, outcome, ctx) => outcome.Value switch
        {
            Computed { Request.By: 7 } answer => ctx.Persist(new Incremented(answer.Value))
                .Schedule(Key, TimeSpan.FromHours(1), new Increment(10)).Reply(answer.Request, new Accepted()),
            _ => Counter.OnOutcome(state, outcome, ctx),
        },
    };

    [Theory]
    [InlineData("store rejects schedule")]
    [InlineData("journal rejects after schedule")]
    public async Task A_schedule_is_stored_first_and_a_failed_decision_keeps_the_old_state(string failure)
    {
        var entity = DurableCounterRef("schedule");
        await entity.Ask(new Increment(4), AskCancellation());
        if (failure == "store rejects schedule")
        {
            _store.Failing = true;
            var error = await Assert.ThrowsAsync<InvalidOperationException>(() => entity.Ask(new Increment(-1), AskCancellation()));
            Assert.Contains("schedule reminder", error.Message);
            Assert.Empty(await Stored("schedule"));
            Assert.Equal(4, await CountOf(entity));
            return;
        }

        await WithJournalWrite(write => write.Reject(), async () =>
            await Assert.ThrowsAnyAsync<Exception>(() => entity.Ask(new Increment(-1), AskCancellation())));
        Assert.Equal(4, await CountOf(entity));
        var stale = Assert.Single(await Stored("schedule"));
        stale.Deliver(Sys);
        await AwaitAssertAsync(async () => Assert.Equal(14, await CountOf(entity)), cancellationToken: TestCancellation);
    }

    [Theory]
    [InlineData("journal rejects before cancel")]
    [InlineData("store rejects cancel")]
    public async Task A_cancel_runs_only_after_the_journal_and_an_extra_reminder_uses_current_state(string failure)
    {
        var entity = DurableCounterRef("cancel");
        await entity.Ask(new Increment(-1), AskCancellation());
        _store.RefuseRemovalOf = Key;
        if (failure == "journal rejects before cancel")
        {
            await WithJournalWrite(write => write.Reject(), async () =>
                await Assert.ThrowsAnyAsync<Exception>(() => entity.Ask(new Increment(-2), AskCancellation())));
            Assert.Equal(0, _store.FailedRemovals);
            Assert.Equal(1, await CountOf(entity));
        }
        else
        {
            var error = await Assert.ThrowsAsync<InvalidOperationException>(() => entity.Ask(new Increment(-2), AskCancellation()));
            Assert.Contains("cancel reminder", error.Message);
            Assert.Equal(1, _store.FailedRemovals);
            Assert.Equal(3, await CountOf(entity));
        }

        Assert.Single(await Stored("cancel")).Deliver(Sys);
        var expected = failure == "store rejects cancel" ? 13 : 11;
        await AwaitAssertAsync(async () => Assert.Equal(expected, await CountOf(entity)), cancellationToken: TestCancellation);
    }

    [Fact]
    public async Task A_refused_timer_in_an_answer_retries_the_decision_without_reissuing_work()
    {
        var entity = DurableCounterRef("answer");
        var asked = entity.Ask(new IncrementViaService(7, Wait: true), AskCancellation());
        await entity.WaitForStateAsync(state => state.Pending is { By: 7 }, AskCancellation());
        var wake = Assert.Single(await Stored("answer"), reminder => reminder.Message is WorkWake);
        Assert.Equal(ReminderRetryPolicy.UntilAcknowledged, wake.RetryPolicy);
        _store.Failing = true;
        Gate.Open();
        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => asked);
        Assert.Contains("schedule reminder", failure.Message);
        Assert.Equal(0, await CountOf(entity));

        _store.Failing = false;
        await entity.WaitForStateAsync(state => state.Count == 14, AskCancellation());
        Assert.Single(Recorder.Entries, entry => entry == "compute:7");
        Assert.Single(await Stored("answer"), reminder => reminder.Key.Name == Key);
    }

    private Task<IReadOnlyList<ScheduledReminder>> Stored(string id) =>
        _store.GetRemindersForEntityAsync(new ReminderEntity(Counter.TypeName.Value, id), ct: AskCancellation());
}

public sealed class UnsupportedReminderStorageSpecs(ITestOutputHelper output) : CounterHostingSpec(output)
{
    private readonly LegacyReminderStorage _store = new();

    protected override ShardedHosting? Sharding => null;
    protected override IReminderStorage CreateReminderStorage(ActorSystem system) => _store;

    protected override EntityDefinition<CounterState, CounterCommand, CounterEvent> Definition => Counter.Definition with
    {
        Decide = (state, command, ctx) => command.Value is Increment { By: 1 } request
            ? ctx.Persist(new Incremented(1)).Schedule("unsupported", TimeSpan.FromHours(1), new Increment(2))
                .Reply(request, new Accepted())
            : Counter.Decide(state, command, ctx),
    };

    [Fact]
    public async Task A_store_without_retry_policy_support_refuses_the_decision_before_it_writes()
    {
        const string id = "unsupported-policy";
        var entity = DurableCounterRef(id);
        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => entity.Ask(new Increment(1), AskCancellation()));
        Assert.Contains("Retry policies require storage implementing IReminderRetryPolicyStorage.", failure.Message);
        Assert.Equal(0, (await entity.GetStateAsync(AskCancellation())).SequenceNr);
        Assert.Equal(0, _store.Writes(id));

        var probe = CreateTestProbe();
        var persistenceId = EntityOptions.DefaultPersistenceIdFactory(new EntityId(id), Counter.TypeName);
        Sys.ActorOf(Props.Create(() => new JournalReader(persistenceId, probe.Ref)));
        Assert.Empty((await probe.ExpectMsgAsync<JournalEntries>(cancellationToken: TestCancellation)).Items);
    }
}
