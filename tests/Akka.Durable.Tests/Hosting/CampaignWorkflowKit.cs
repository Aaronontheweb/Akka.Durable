// slopwatch-ignore: SW002 This test intentionally exercises the durable-await compatibility API.
#pragma warning disable CS0618
using System.Collections.Concurrent;
using Akka.Actor;
using Akka.Cluster.Hosting;
using Akka.Durable.TestKit;
using Akka.Durable.Tests.Fixtures.Campaigns;
using Akka.Hosting;
using Akka.Reminders;
using Akka.Reminders.Storage;
using Akka.Remote.Hosting;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public abstract class CampaignWorkflowKit(ITestOutputHelper output) : DurableEntityTestKit(output)
{
    protected virtual bool Sharded => false;
    protected SwitchableReminderStorage ReminderStorage { get; } = new();
    protected override IReminderStorage CreateReminderStorage(ActorSystem system) => ReminderStorage;
    protected override TimeSpan DefaultAskTimeout => TimeSpan.FromSeconds(25);

    protected override void ConfigureEntities(AkkaConfigurationBuilder builder, IServiceProvider provider)
    {
        if (Sharded)
            builder.WithRemoting("localhost", 0).WithClustering().AddStartup((system, _) =>
            {
                var cluster = Akka.Cluster.Cluster.Get(system);
                cluster.Join(cluster.SelfAddress);
            });
        builder.WithCustomSerializer(CampaignSerializer.CreateSerializerDetails)
            .WithDurableWorkflow(CampaignDelivery.Definition, Sharded ? new ShardedHosting() : null);
    }

    protected WorkflowRunRef<Invoice, CampaignFact, CampaignOutcome> CampaignRef(string id) =>
        CampaignDelivery.Definition.Ref(Sys, new WorkflowId(id));

    protected static Invoice InvoiceDue(string id, DateTimeOffset at) => new(id, at,
        TimeSpan.FromHours(1), TimeSpan.FromHours(2), Reminders: 2);

    protected Task<IReadOnlyList<ScheduledReminder>> RemindersOf(string id) =>
        ReminderStorage.GetRemindersForEntityAsync(new ReminderEntity(CampaignDelivery.Definition.Name.Value, id), ct: TestCancellation);

    protected async Task StopWorkflow(string id)
    {
        var name = CampaignDelivery.Definition.Name.Value;
        var path = Sharded ? $"/system/sharding/{name}/*/{id}" : $"/user/{LocalEntityHost.ActorName(new EntityTypeName(name))}/{id}";
        var actor = await Sys.ActorSelection(path).ResolveOne(TimeSpan.FromSeconds(5), TestCancellation);
        Watch(actor);
        actor.Tell(PoisonPill.Instance);
        await ExpectTerminatedAsync(actor, cancellationToken: TestCancellation);
    }
}

/// <summary>
/// Reminder storage in memory, whose writes of new reminders fail while <see cref="Failing"/> is set. It counts
/// the writes and the deliveries of each entity's reminders.
/// </summary>
public sealed class SwitchableReminderStorage : IConditionalReminderMutationStorage
{
    private readonly InMemoryReminderStorage _inner = new();
    private readonly ConcurrentDictionary<string, int> _writes = new();
    private readonly ConcurrentDictionary<string, int> _deliveries = new();
    private volatile bool _failing;
    private int _failedWrites;
    private int _failedRemovals;

    public bool Failing
    {
        get => _failing;
        set => _failing = value;
    }

    /// <summary>Called with each reminder before it is stored.</summary>
    public Action<ScheduledReminder>? Writing { get; set; }

    /// <summary>The writes refused while <see cref="Failing"/> was set.</summary>
    public int FailedWrites => Volatile.Read(ref _failedWrites);

    public string? RefuseRemovalOf { get; set; }
    public int FailedRemovals => Volatile.Read(ref _failedRemovals);

    /// <summary>The reminders stored for an entity.</summary>
    public int Writes(string entityId) => _writes.GetValueOrDefault(entityId);

    /// <summary>The reminder deliveries to an entity: each one is recorded just before it is sent.</summary>
    public int Deliveries(string entityId) => _deliveries.GetValueOrDefault(entityId);

    public Task<ReminderProtocol.ReminderScheduled> ScheduleReminderAsync(ScheduledReminder reminder, CancellationToken ct = default)
    {
        if (_failing)
        {
            Interlocked.Increment(ref _failedWrites);
            throw new InvalidOperationException("The reminder storage is unavailable.");
        }

        Writing?.Invoke(reminder);
        _writes.AddOrUpdate(reminder.Entity.EntityId, 1, (_, count) => count + 1);
        return _inner.ScheduleReminderAsync(reminder, ct);
    }

    public Task<bool> UpsertReminderOccurrencesAsync(IEnumerable<ScheduledReminder> reminders, CancellationToken ct = default) =>
        _inner.UpsertReminderOccurrencesAsync(reminders, ct);

    // The scheduler marks a reminder as awaiting its ack in this write, then delivers it.
    public async Task<bool> CommitReminderMutationsAsync(ReminderMutationBatch mutationBatch, CancellationToken ct = default)
    {
        var committed = await _inner.CommitReminderMutationsAsync(mutationBatch, ct);
        if (committed)
            foreach (var delivered in mutationBatch.AwaitingAckReminders)
                _deliveries.AddOrUpdate(delivered.Entity.EntityId, 1, (_, count) => count + 1);
        return committed;
    }

    public Task<ReminderProtocol.RemindersCancelled> CancelReminderAsync(ReminderEntity entity, ReminderKey key, CancellationToken ct = default)
    {
        if (key.Name == RefuseRemovalOf)
        {
            Interlocked.Increment(ref _failedRemovals);
            throw new InvalidOperationException("The reminder storage refused the removal.");
        }

        return _inner.CancelReminderAsync(entity, key, ct);
    }

    public Task<IReadOnlyList<ScheduledReminder>> GetRemindersForEntityAsync(
        ReminderEntity entity, int take = 10, int skip = 0, CancellationToken ct = default) =>
        _inner.GetRemindersForEntityAsync(entity, take, skip, ct);

    public Task<ReminderProtocol.RemindersCancelled> CancelAllRemindersForEntityAsync(ReminderEntity entity, CancellationToken ct = default) =>
        _inner.CancelAllRemindersForEntityAsync(entity, ct);

    public Task<ReminderOverview> GetRemindersOverviewAsync(DateTimeOffset now, CancellationToken ct = default) =>
        _inner.GetRemindersOverviewAsync(now, ct);

    public Task<PendingRemindersWithSummary> GetNextRemindersAsync(
        DateTimeOffset untilDeadline, DateTimeOffset now, ReminderBatchSize maxCount, CancellationToken ct = default) =>
        _inner.GetNextRemindersAsync(untilDeadline, now, maxCount, ct);

    public Task<bool> MarkRemindersAsCompletedAsync(IEnumerable<CompletedReminder> keys, CancellationToken ct = default) =>
        _inner.MarkRemindersAsCompletedAsync(keys, ct);

    public Task<bool> CleanUpCompletedRemindersAsync(DateTimeOffset olderThan, CancellationToken ct = default) =>
        _inner.CleanUpCompletedRemindersAsync(olderThan, ct);

    public Task<int> ExpireRemindersAsync(DateTimeOffset now, CancellationToken ct = default) =>
        _inner.ExpireRemindersAsync(now, ct);

    public Task<bool> MarkRemindersAsAwaitingAckAsync(IEnumerable<AwaitingAckReminder> reminders, CancellationToken ct = default) =>
        _inner.MarkRemindersAsAwaitingAckAsync(reminders, ct);

    public Task<IReadOnlyList<ScheduledReminder>> GetTimedOutAckRemindersAsync(
        DateTimeOffset now, ReminderBatchSize maxCount, CancellationToken ct = default) =>
        _inner.GetTimedOutAckRemindersAsync(now, maxCount, ct);

    public Task<ScheduledReminder?> GetAwaitingAckReminderAsync(
        ReminderEntity entity, ReminderKey key, DateTimeOffset dueTimeUtc, CancellationToken ct = default) =>
        _inner.GetAwaitingAckReminderAsync(entity, key, dueTimeUtc, ct);

    public Task<ReminderOccurrenceStatus?> GetReminderOccurrenceStatusAsync(
        ReminderEntity entity, ReminderKey key, DateTimeOffset dueTimeUtc, CancellationToken ct = default) =>
        _inner.GetReminderOccurrenceStatusAsync(entity, key, dueTimeUtc, ct);

    public Task<DateTimeOffset?> GetNextAwaitingAckDeadlineAsync(CancellationToken ct = default) =>
        _inner.GetNextAwaitingAckDeadlineAsync(ct);

    public Task<AckResult> AcknowledgeReminderAsync(
        ReminderEntity entity, ReminderKey key, DateTimeOffset dueTimeUtc, DateTimeOffset ackedAt, CancellationToken ct = default) =>
        _inner.AcknowledgeReminderAsync(entity, key, dueTimeUtc, ackedAt, ct);

    public Task<IReadOnlyList<AckResult>> AcknowledgeRemindersAsync(
        IEnumerable<ReminderAcknowledgement> acknowledgements, CancellationToken ct = default) =>
        _inner.AcknowledgeRemindersAsync(acknowledgements, ct);
}
