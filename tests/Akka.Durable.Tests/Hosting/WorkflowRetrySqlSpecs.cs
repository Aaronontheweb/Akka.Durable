// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using Akka.Actor;
using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Akka.Persistence.Sql.Hosting;
using Akka.Reminders;
using LinqToDB;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class WorkflowRetrySqlSpecs : IDisposable
{
    private readonly DirectoryInfo _temporary = Directory.CreateTempSubdirectory("workflow-retry-");
    private static readonly TimeSpan Minute = TimeSpan.FromMinutes(1);
    private static readonly WorkflowId Id = new("retry");

    [Fact]
    public async Task Attempt_numbers_and_the_next_backoff_date_survive_a_sqlite_restart()
    {
        using var timeout = Deadline();
        var ct = timeout.Token;
        var first = new RetryProvider { Answer = (attempt, _) => Fail(attempt) };
        var second = new RetryProvider();
        DateTimeOffset? due;
        using (var writer = await Host(first, RetryingWorkflow.Definition, ct))
        {
            var run = Ref(writer, RetryingWorkflow.Definition);
            await run.Start(new AwaitInvoice(Id.Value), ct);
            (await WaitForRetry(writer, run, 1, Minute, ct)).Deliver(SystemOf(writer));
            var wake = await WaitForRetry(writer, run, 2, 2 * Minute, ct);
            due = wake.StoredFor();
            Assert.Equal([1, 2], first.Attempts.Select(call => call.Attempt));
            await writer.StopAsync(ct);
        }

        using (var recovered = await Host(second, RetryingWorkflow.Definition, ct))
        {
            var run = Ref(recovered, RetryingWorkflow.Definition);
            var waiting = await run.GetStatusAsync(ct);
            Assert.Equal(due, waiting.NextWake);
            Assert.NotNull(waiting.PendingCall);
            Assert.Empty(waiting.History);
            Assert.Empty(second.Attempts);

            var wake = await StoredWake(recovered, RetryingWorkflow.Definition, ct);
            Assert.Equal(due, wake.StoredFor());
            wake.Deliver(SystemOf(recovered));
            Assert.Equal("17", await run.WaitForOutcome(ct));
            Assert.Equal(3, Assert.Single(second.Attempts).Attempt);
            Assert.Single(first.Attempts.Concat(second.Attempts).Select(call => call.Id).Distinct());
            await recovered.StopAsync(ct);
        }

        var final = new RetryProvider();
        using var reader = await Host(final, RetryingWorkflow.Definition, ct);
        Assert.Equal("17", await Ref(reader, RetryingWorkflow.Definition).WaitForOutcome(ct));
        Assert.Empty(final.Attempts);
        await reader.StopAsync(ct);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_call_with_no_policy_uses_default_backoff_and_commits_one_success(bool failsBeforeSuccess)
    {
        using var timeout = Deadline();
        var ct = timeout.Token;
        TimeSpan[] delays = failsBeforeSuccess
            ? [.. new[] { 1, 2, 4, 8, 16, 32, 60, 60 }.Select(seconds => TimeSpan.FromSeconds(seconds))]
            : [];
        var provider = new RetryProvider
        {
            Answer = (attempt, _) => attempt <= delays.Length ? Fail(attempt) : Task.FromResult(17),
        };
        using var host = await Host(provider, DefaultRetryWorkflow.Definition, ct);
        var run = Ref(host, DefaultRetryWorkflow.Definition);
        await run.Start(new AwaitInvoice(Id.Value), ct);
        for (var index = 0; index < delays.Length; index++)
            (await WaitForRetry(host, run, index + 1, delays[index], ct)).Deliver(SystemOf(host));

        Assert.Equal("17", await run.WaitForOutcome(ct));
        Assert.Equal(Enumerable.Range(1, delays.Length + 1), provider.Attempts.Select(call => call.Attempt));
        Assert.Single(provider.Attempts.Select(call => call.Id).Distinct());
        var journal = Events(host);
        Assert.Equal(Enumerable.Range(1, delays.Length).Select(attempt => $"failed {attempt}"),
            journal.OfType<RunAttemptFailed>().Select(failure => failure.Error));
        Assert.Equal(WorkflowAnswerKind.Value, Assert.Single((await run.GetStatusAsync(ct)).History).AnswerKind);
        Assert.Single(journal.OfType<RunFinished>());
        await host.StopAsync(ct);
    }

    [Fact]
    public async Task A_signal_during_backoff_waits_in_the_inbox_without_changing_the_retry()
    {
        using var timeout = Deadline();
        var ct = timeout.Token;
        var second = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var provider = new RetryProvider
        {
            Answer = (attempt, cancel) => attempt == 1 ? Fail(attempt) : second.Task.WaitAsync(cancel),
        };
        using var host = await Host(provider, RetryThenWaitWorkflow.Definition, ct);
        var run = Ref(host, RetryThenWaitWorkflow.Definition);
        await run.Start(new AwaitInvoice(Id.Value), ct);
        var wake = await WaitForRetry(host, run, 1, Minute, ct);

        Assert.Equal(WorkflowSignalStatus.Accepted, await run.Signal(new AwaitVoid("approved", "billing"), "approval", ct));
        var held = Assert.Single(Events(host).OfType<RunSignalHeld>());
        Assert.Equal("approval", held.Id);
        var pending = await run.GetStatusAsync(ct);
        Assert.Equal(1, pending.Step);
        Assert.NotNull(pending.PendingCall);
        Assert.Empty(pending.History);
        Assert.Equal(wake.StoredFor(), pending.NextWake);
        Assert.Single(provider.Attempts);

        wake.Deliver(SystemOf(host));
        second.SetResult(17);
        Assert.Equal("17/approved", await run.WaitForOutcome(ct));
        var finished = await run.GetStatusAsync(ct);
        Assert.Equal([WorkflowAnswerKind.Value, WorkflowAnswerKind.Signal], finished.History.Select(step => step.AnswerKind));
        Assert.Equal(["approval"], finished.ConsumedSignals);
        Assert.Equal([1, 2], provider.Attempts.Select(call => call.Attempt));
        Assert.Single(provider.Attempts.Select(call => call.Id).Distinct());
        await host.StopAsync(ct);
    }

    [Fact]
    public async Task A_late_answer_is_dropped_while_the_next_attempt_is_running()
    {
        using var timeout = Deadline();
        var ct = timeout.Token;
        var first = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var second = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstReturned = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var provider = new RetryProvider
        {
            Answer = async (attempt, cancel) =>
            {
                if (attempt == 1)
                {
                    var late = await first.Task;
                    firstReturned.SetResult();
                    return late;
                }
                secondStarted.SetResult();
                return await second.Task.WaitAsync(cancel);
            },
        };
        using var host = await Host(provider, RetryingWorkflow.Definition, ct);
        var run = Ref(host, RetryingWorkflow.Definition);
        await run.Start(new AwaitInvoice(Id.Value), ct);
        (await WaitForRetry(host, run, 1, Minute, ct)).Deliver(SystemOf(host));
        await secondStarted.Task.WaitAsync(ct);

        first.SetResult(99);
        await firstReturned.Task.WaitAsync(ct);
        var pending = await run.GetStatusAsync(ct);
        Assert.NotNull(pending.PendingCall);
        Assert.Empty(pending.History);
        second.SetResult(22);
        Assert.Equal("22", await run.WaitForOutcome(ct));
        Assert.Equal(22, Assert.Single((await run.GetStatusAsync(ct)).History).ReadAnswer());
        Assert.Equal([1, 2], provider.Attempts.Select(call => call.Attempt));
        await host.StopAsync(ct);
    }

    private static Task<int> Fail(int attempt) => Task.FromException<int>(new InvalidOperationException($"failed {attempt}"));

    private static CancellationTokenSource Deadline()
    {
        var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(30));
        return timeout;
    }

    private static ActorSystem SystemOf(IHost host) => host.Services.GetRequiredService<ActorSystem>();

    private static object[] Events(IHost host) =>
        host.Services.GetRequiredService<Observations>().Events.Select(saved => saved.Event).ToArray();

    private static WorkflowRunRef<AwaitInvoice, AwaitInvoiceSignal, string> Ref(IHost host,
        WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> definition) => definition.Ref(SystemOf(host), Id);

    private static async Task<ScheduledReminder> StoredWake(IHost host,
        WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> definition, CancellationToken ct) =>
        Assert.Single((await SystemOf(host).ReminderClient().CreateClient(definition.Name.Value, Id.Value)
            .ListRemindersAsync(ct)).Reminders);

    private static async Task<ScheduledReminder> WaitForRetry(IHost host,
        WorkflowRunRef<AwaitInvoice, AwaitInvoiceSignal, string> run, int attempt, TimeSpan wait, CancellationToken ct)
    {
        var waiting = await run.WaitForStatusAsync(status => status.NextWake is { } next &&
            Events(host).OfType<RunAttemptFailed>().Any(failure => failure.Number == attempt && next == failure.At + wait), ct);
        var wake = await StoredWake(host, host.Services.GetRequiredService<WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string>>(), ct);
        wake.IsWakeFor(waiting.State.NextWake!.Value);
        return wake;
    }

    private async Task<IHost> Host(RetryProvider provider, WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> definition,
        CancellationToken ct)
    {
        var database = Path.Combine(_temporary.FullName, "journal.db");
        var host = new HostBuilder().ConfigureServices(services =>
        {
            services.AddSingleton(provider).AddSingleton(definition).AddSingleton<Observations>().AddDurableObserver<RecordingObserver>();
            services.AddAkka("workflow-retry", builder => builder
                .WithSqlPersistence(connectionString: $"Data Source={database}", providerName: ProviderName.SQLiteMS)
                .WithLocalReminders(r => r.WithResolver(system => new DurableEntityReminderResolver(system)))
                .WithCustomSerializer(AwaitInvoiceSerializer.CreateSerializerDetails)
                .WithDurableWorkflow(definition, options: EntityOptions.Default with { WorkTimeout = TimeSpan.FromSeconds(5) }));
        }).Build();
        await host.StartAsync(ct);
        return host;
    }

    public void Dispose()
    {
        Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
        _temporary.Delete(recursive: true);
    }

    public sealed class DefaultRetryWorkflow(RetryProvider provider) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
    {
        public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<DefaultRetryWorkflow>();

        protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx) =>
            (await ctx.Call(() => provider.Read(Durable.Delivery, Durable.Token))).ToString(System.Globalization.CultureInfo.InvariantCulture);
    }

    public sealed class RetryThenWaitWorkflow(RetryProvider provider) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
    {
        public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<RetryThenWaitWorkflow>();

        protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
        {
            var answer = await ctx.Call(() => provider.Read(Durable.Delivery, Durable.Token), Retry.Every(Minute, 2), _ => -1);
            return (await ctx.Wait()) switch { AwaitVoid signal => $"{answer}/{signal.Reason}" };
        }
    }
}
