// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using System.Collections.Concurrent;
using Akka.Actor;
using Akka.Cluster.Hosting;
using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures;
using Akka.Hosting;
using Akka.Reminders;
using Akka.Reminders.Storage;
using Akka.Remote.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class RetryProvider
{
    public RetryPolicy Policy { get; set; } = Retry.Backoff(TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5), 6);
    public ConcurrentQueue<WorkDelivery> Attempts { get; } = new();
    public Func<int, CancellationToken, Task<int>> Answer { get; set; } = (_, _) => Task.FromResult(17);

    public Task<int> Read(WorkDelivery delivery, CancellationToken cancellation)
    {
        Attempts.Enqueue(delivery);
        return Answer(delivery.Attempt, cancellation);
    }
}

public sealed class RetryingWorkflow(RetryProvider provider) : Workflow<AwaitInvoice, AwaitInvoiceSignal, string>
{
    public static readonly WorkflowType<AwaitInvoice, AwaitInvoiceSignal, string> Definition = Define<RetryingWorkflow>("retry-workflow");

    protected override async Durable<string> Run(AwaitInvoice input, WorkflowContext<AwaitInvoiceSignal> ctx)
    {
        var answer = provider.Policy is BoundedRetry bounded
            ? await ctx.Call(() => provider.Read(Durable.Delivery, Durable.Token), bounded, gaveUp: _ => -1)
            : await ctx.Call(() => provider.Read(Durable.Delivery, Durable.Token), (UnboundedRetry)provider.Policy);
        return answer.ToString(System.Globalization.CultureInfo.InvariantCulture);
    }
}

public abstract class WorkflowRetryKit(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    protected static readonly TimeSpan Minute = TimeSpan.FromMinutes(1);
    protected RetryProvider Provider { get; } = new();
    protected SwitchableReminderStorage ReminderStorage { get; } = new();
    protected virtual bool Sharded => false;
    protected virtual TimeSpan WorkTimeout => TimeSpan.FromSeconds(10);

    protected override IReminderStorage CreateReminderStorage(ActorSystem system) => ReminderStorage;

    protected override void ConfigureTestServices(HostBuilderContext context, IServiceCollection services) => services.AddSingleton(Provider);
    protected virtual void ConfigureMore(AkkaConfigurationBuilder builder) { }

    protected sealed override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider)
    {
        if (Sharded)
            builder.WithRemoting("localhost", 0).WithClustering().AddStartup((system, _) =>
            {
                var cluster = Akka.Cluster.Cluster.Get(system);
                cluster.Join(cluster.SelfAddress);
            });
        builder.WithCustomSerializer(AwaitInvoiceSerializer.CreateSerializerDetails)
            .WithDurableWorkflow(RetryingWorkflow.Definition, Sharded ? new ShardedHosting() : null, options: EntityOptions.Default with { WorkTimeout = WorkTimeout });
        ConfigureMore(builder);
    }

    protected void FailFirst(int count) => Provider.Answer = (attempt, _) => attempt <= count
        ? Task.FromException<int>(new InvalidOperationException($"failed {attempt}")) : Task.FromResult(17);

    protected WorkflowRunRef<AwaitInvoice, AwaitInvoiceSignal, string> Run(string id) =>
        RetryingWorkflow.Definition.Ref(Sys, new WorkflowId(id));

    protected Task<IReadOnlyList<ScheduledReminder>> RemindersOf(string id) =>
        ReminderStorage.GetRemindersForEntityAsync(new ReminderEntity(RetryingWorkflow.Definition.Name.Value, id), ct: TestCancellation);

    private protected async Task<object[]> JournalOf(string id)
    {
        var probe = CreateTestProbe();
        Sys.ActorOf(Props.Create(() => new JournalReader($"workflow/{RetryingWorkflow.Definition.Name.Value}/{id}", probe.Ref)));
        return await probe.ExpectMsgAsync<object[]>(cancellationToken: TestCancellation);
    }

    protected async Task<ScheduledReminder> AwaitRetry(string id, int attempt, TimeSpan wait)
    {
        ScheduledReminder? stored = null;
        await AwaitAssertAsync(async () =>
        {
            var failure = Assert.Single((await JournalOf(id)).OfType<RunAttemptFailed>(), record => record.Number == attempt);
            stored = Assert.Single(await RemindersOf(id));
            stored.IsWakeFor(failure.At + wait);
        }, cancellationToken: TestCancellation);
        return stored!;
    }

    protected async Task Stop(string id)
    {
        var name = new EntityTypeName(RetryingWorkflow.Definition.Name.Value);
        var path = Sharded ? $"/system/sharding/{name.Value}/*/{id}" : $"/user/{LocalEntityHost.ActorName(name)}/{id}";
        var actor = await Sys.ActorSelection(path).ResolveOne(TimeSpan.FromSeconds(5), TestCancellation);
        Watch(actor);
        actor.Tell(PoisonPill.Instance);
        await ExpectTerminatedAsync(actor, cancellationToken: TestCancellation);
    }
}
