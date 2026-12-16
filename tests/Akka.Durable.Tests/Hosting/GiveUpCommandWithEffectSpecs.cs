using Akka.Actor;
using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Akka.Serialization.V2;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using CounterContext = Akka.Durable.DecisionContext<Akka.Durable.Tests.Fixtures.CounterState, Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;
using CounterDecision = Akka.Durable.Decision<Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;

namespace Akka.Durable.Tests.Hosting;

[AkkaSerializable(Manifest = "counter-publish-mail-v1", AllowEmpty = true)]
public sealed record PublishMail : ICounterProtocol;

[AkkaSerializable(Manifest = "counter-give-up-mail-failed-v1")]
public sealed record GiveUpMailFailed([property: AkkaField(0)] string? Recipient) : ICounterProtocol;

public sealed class GiveUpCommandWithEffectSpecs(ITestOutputHelper output) : CounterHostingSpec(output)
{
    private static readonly EntityDefinition<CounterState, CounterCommand, CounterEvent> WithMail =
        Counter.CreateDefinition(effects: effects => effects
            .Effect((EffectContext context, Mail mail, PublishMail _) => mail.Publish(),
                gaveUp: (_, _) => new GiveUpMailFailed(null), retry: Retry.Once)
            .Effect((EffectContext context, Mail mail, NoHandler e) => mail.Send(e.Note),
                gaveUp: (e, _) => new GiveUpMailFailed(e.Note), retry: Retry.Once)) with { Decide = Decide, OnOutcome = OnOutcome };

    protected override ShardedHosting? Sharding => null;
    protected override EntityDefinition<CounterState, CounterCommand, CounterEvent> Definition => WithMail;

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services)
    {
        base.ConfigureTestServices(context, services);
        services.AddScoped<Mail>();
    }

    private static CounterDecision Decide(CounterState state, CounterCommand command, CounterContext ctx) =>
        command switch
        {
            NoHandler { Note: "publish" } => ctx.Then(Work.Issue(new PublishMail())),
            NoHandler request => ctx.Then(Work.Issue(request)),
            _ => Counter.Decide(state, command, ctx),
        };

    private static CounterDecision OnOutcome(CounterState state, CounterOutcome outcome, CounterContext ctx) =>
        outcome switch
        {
            GiveUpMailFailed { Recipient: { } recipient } =>
                ctx.Persist(new GaveUpNoted($"postponed:{recipient}", EndsServiceIncrement: false)),
            GiveUpMailFailed => ctx.Ignore(),
            _ => Counter.OnOutcome(state, outcome, ctx),
        };

    public sealed class Mail
    {
        public Task Send(string recipient) => throw new InvalidOperationException("mail unavailable");
        public Task Publish() => throw new InvalidOperationException("publisher unavailable");
    }

    [Theory]
    [InlineData("recipient@example.com", "postponed:recipient@example.com", 2)]
    [InlineData("publish", null, 1)]
    public async Task Only_the_reminders_give_up_changes_state(string value, string? reason, int writesBeforeSettlement)
    {
        var entity = DurableCounterRef("invoice");
        entity.Tell(new NoHandler(value));

        await AwaitAssertAsync(async () =>
        {
            var state = await entity.GetStateAsync(AskCancellation());
            Assert.Equal(writesBeforeSettlement + 1, state.SequenceNr);
            Assert.Equal(reason, state.State.LastGaveUp);
            Assert.Empty(await entity.GetPendingWorkAsync(AskCancellation()));
        }, cancellationToken: TestCancellation);
    }

    [Fact]
    public void The_two_give_up_continuations_use_only_their_own_context()
    {
        var scenario = DeciderScenario.For(WithMail);
        var recipient = new NoHandler("recipient@example.com");
        var publication = new NoHandler("publish");
        scenario.WhenWorkGaveUp(Assert.Single(scenario.When(recipient).Work))
            .ThenPersisted(new GaveUpNoted("postponed:recipient@example.com", EndsServiceIncrement: false));
        scenario.WhenWorkGaveUp(Assert.Single(scenario.When(publication).Work)).ThenIgnored();
    }
}
