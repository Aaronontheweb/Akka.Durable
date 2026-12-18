using System.Diagnostics;
using Akka.Actor;
using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Xunit;

namespace Akka.Durable.Tests;

/// <summary>
/// How long a call waits for its reply, now that Akka's ask timeout defaults to 5 seconds.
/// <para>
/// Work sent to an entity or a workflow waits until its token is cancelled. The token carries
/// <see cref="EntityOptions.WorkTimeout"/>. Akka's ask timeout does not end the wait sooner: an attempt cut short by it
/// would fail as an ordinary error, and not as a timeout whose outcome is unknown.
/// </para>
/// <para>
/// A call through a ref waits for the caller's token when it can be cancelled. With no such token, the ask timeout
/// ends the wait.
/// </para>
/// </summary>
public sealed class AskWaitSpecs(ITestOutputHelper output) : Akka.Hosting.TestKit.TestKit(output: output)
{
    private static readonly TimeSpan AskTimeout = TimeSpan.FromMilliseconds(200);
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(1);

    protected override void ConfigureAkka(AkkaConfigurationBuilder builder, IServiceProvider provider) =>
        builder.AddHocon($"akka.actor.ask-timeout = {AskTimeout.TotalMilliseconds}ms", HoconAddMode.Prepend);

    [Fact]
    public async Task Work_waits_for_its_token_and_not_for_the_ask_timeout()
    {
        var route = new WorkTargetRoute(CreateTestProbe().Ref, typeof(object)); // the target never replies
        using var deadline = new CancellationTokenSource(Deadline);
        var clock = Stopwatch.StartNew();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => route.Ask("silent", "hello", null, deadline.Token));

        Assert.True(clock.Elapsed >= Deadline - TimeSpan.FromMilliseconds(100), $"The wait ended after {clock.Elapsed}.");
    }

    [Fact]
    public async Task A_ref_call_with_a_token_waits_for_the_token()
    {
        var entity = new EntityRef<CounterCommand>(new EntityId("silent"), CreateTestProbe().Ref, HeaderPropagation.None);
        using var deadline = new CancellationTokenSource(Deadline);
        var clock = Stopwatch.StartNew();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => entity.Ask(new GetCount(), deadline.Token));

        Assert.True(clock.Elapsed >= Deadline - TimeSpan.FromMilliseconds(100), $"The wait ended after {clock.Elapsed}.");
    }

    [Fact]
    public async Task A_ref_call_without_a_token_ends_at_the_ask_timeout()
    {
        var entity = new EntityRef<CounterCommand>(new EntityId("silent"), CreateTestProbe().Ref, HeaderPropagation.None);

        await Assert.ThrowsAsync<AskTimeoutException>(() => entity.Ask(new GetCount(), CancellationToken.None))
            .WaitAsync(Deadline, TestContext.Current.CancellationToken);
    }
}
