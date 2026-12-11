using Akka.Cluster.Hosting;
using Akka.Durable.Tests.Fixtures;
using Akka.Reminders;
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
        .Effect((UnavailableMailer mailer, Noop _) => mailer.Send(Durable.Token),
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
