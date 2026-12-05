using Akka.Actor;
using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using CounterContext = Akka.Durable.DecisionContext<Akka.Durable.Tests.Fixtures.CounterState, Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;
using CounterDecision = Akka.Durable.Decision<Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;
using CounterWork = Akka.Durable.Work<Akka.Durable.Tests.Fixtures.CounterState, Akka.Durable.Tests.Fixtures.CounterCommand, Akka.Durable.Tests.Fixtures.CounterEvent>;

namespace Akka.Durable.Tests.Hosting;

public sealed class GiveUpCommandWithEffectSpecs(ITestOutputHelper output) : CounterHostingSpec(output)
{
    private static readonly EntityDefinition<CounterState, CounterCommand, CounterEvent> WithMail =
        Counter.Definition with { Decide = Decide };

    protected override ShardedHosting? Sharding => null;
    protected override EntityDefinition<CounterState, CounterCommand, CounterEvent> Definition => WithMail;

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services)
    {
        base.ConfigureTestServices(context, services);
        services.AddScoped<Mail>();
    }

    private static CounterDecision Decide(CounterState state, CounterCommand command, CounterContext ctx)
    {
        if (command is not NoHandler request)
            return Counter.Decide(state, command, ctx);
        return ctx.None().Then(Build(request));
    }

    private static CounterWork Build(NoHandler request) => request.Note == "publish"
        ? CounterWork.Call((Mail mail) => mail.Publish(), Retry.Once, gaveUp: IgnorePublicationFailure)
        : CounterWork.Call((Mail mail) => mail.Send(request.Note), Retry.Once, with: request.Note, gaveUp: PostponeReminder);

    private static CounterDecision PostponeReminder(CounterState state, string recipient, CounterContext ctx) =>
        ctx.Persist(new GaveUpNoted($"postponed:{recipient}", EndsServiceIncrement: false));

    private static CounterDecision IgnorePublicationFailure(CounterState state, CounterContext ctx) =>
        ctx.Ignore();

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
