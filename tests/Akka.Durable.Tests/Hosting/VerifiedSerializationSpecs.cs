using Akka.Durable.Tests.Fixtures;
using Akka.Durable.Tests.Fixtures.Campaigns;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

/// <summary>
/// With <c>VerifyMessageSerialization</c> on, every message is serialized and read back, including the journal's
/// internal reply to a persist. Entities and workflows whose events are C# unions must keep their values through
/// persisting, restarting and recovering.
/// </summary>
public sealed class VerifiedSerializationEntitySpecs(ITestOutputHelper output) : CounterHostingSpec(output)
{
    protected override ShardedHosting? Sharding => null;

    protected override bool VerifyMessageSerialization => true;

    [Fact]
    public async Task Union_events_survive_several_persists_a_restart_and_recovery()
    {
        var counter = DurableCounterRef("v1");
        await counter.Ask(new Increment(2), AskCancellation());
        await counter.Ask(new Increment(3), AskCancellation());
        await counter.Ask(new LockCounter(), AskCancellation());

        Assert.Equal(new CounterState(5, true), (await counter.GetStateAsync(AskCancellation())).State);

        await counter.Ask(new Shutdown(), AskCancellation());

        // The next read activates a new actor, which recovers from the journal.
        var recovered = await counter.GetStateAsync(AskCancellation());
        Assert.Equal(new CounterState(5, true), recovered.State);
        Assert.True(recovered.SequenceNr >= 3);
    }

    [Fact]
    public async Task Every_kind_of_fault_injection_reaches_the_journal_and_the_snapshot_store()
    {
        var ran = 0;
        Task Count() { ran++; return Task.CompletedTask; }

        await WithJournalWrite(write => write.Fail(), Count);
        await WithJournalRecovery(recovery => recovery.Fail(), Count);
        await WithSnapshotSave(save => save.Fail(), Count);
        await WithSnapshotLoad(load => load.Fail(), Count);
        await WithSnapshotDelete(delete => delete.Fail(), Count);

        Assert.Equal(5, ran);
    }
}

public abstract class VerifiedSerializationWorkflowSpecs(ITestOutputHelper output) : CampaignWorkflowKit(output)
{
    protected override bool VerifyMessageSerialization => true;

    [Fact]
    public async Task A_workflow_with_union_events_keeps_its_values_through_persists_a_restart_and_recovery()
    {
        var longTime = TimeSpan.FromHours(1);
        var campaign = CampaignRef("v1");
        await campaign.Start(
            new Invoice("v1", DateTimeOffset.UtcNow + longTime, longTime, longTime, Reminders: 2), AskCancellation());
        await campaign.Signal(new SendNow(), "now", AskCancellation());

        Assert.Equal(1, (await campaign.GetStatusAsync(AskCancellation())).Step!.Reminders);

        await StopWorkflow("v1");
        await campaign.WaitForStatusAsync(s => s.Step?.Reminders == 1, AskCancellation());

        Assert.Equal(1, (await campaign.GetStatusAsync(AskCancellation())).Step!.Reminders);
    }
}

public sealed class LocalVerifiedSerializationWorkflowSpecs(ITestOutputHelper output)
    : VerifiedSerializationWorkflowSpecs(output)
{
    protected override bool Sharded => false;
}

public sealed class ShardedVerifiedSerializationWorkflowSpecs(ITestOutputHelper output)
    : VerifiedSerializationWorkflowSpecs(output)
{
    protected override bool Sharded => true;
}
