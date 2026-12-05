using System.Text;
using Xunit;

namespace RenewalBilling.Tests;

public sealed class BillingRecoverySpecs(ITestOutputHelper output)
{
    private static readonly BillingStatus Paid = new("Paid", "Captured", "Paid");
    private static readonly BillingStatus Voided = new("Voided", "Closed", "Closed");

    [Fact]
    public async Task An_unavailable_invoice_row_gates_collection_until_it_commits()
    {
        await using var host = new BillingProcess(output);
        host.SetMode("hold-row");
        await host.StartAsync();

        await IssueAgainstUnavailableRow(host);

        host.SetMode("normal");
        await host.UntilAsync(() => host.Outside("SELECT COUNT(*) FROM invoice_rows") == 1,
            "the invoice row committed");
        await AssertPaidSettlement(host);
    }

    [Fact]
    public async Task Voiding_before_the_invoice_row_commits_prevents_collection()
    {
        await using var host = new BillingProcess(output);
        host.SetMode("hold-row");
        await host.StartAsync();

        await IssueAgainstUnavailableRow(host);
        Assert.Equal("Voided", (await host.SendAsync("void inv")).GetString());

        host.SetMode("normal");
        await host.UntilAsync(() => host.Outside("SELECT COUNT(*) FROM invoice_rows") == 1,
            "the invoice row committed");
        // The row write is the only issued effect in this case.
        await host.UntilAsync(() => host.Journal("""
            SELECT COUNT(*) FROM journal
              WHERE persistence_id = 'invoice-inv' AND manifest = 'durable-effect-acknowledged-v1'
            """) == 1, "the voided invoice handled row completion");

        await Issue(host);
        Assert.Equal(new BillingStatus("Voided", "Missing", "NotStarted"), await ReadStatus(host));
        Assert.Equal(0, CallCount(host, "confirm"));
    }

    [Fact]
    public async Task A_confirmed_processor_close_releases_a_pending_void_without_charging()
    {
        await using var host = new BillingProcess(output);
        host.SetMode("unknown");
        await host.StartAsync();

        await IssueAndRequestVoid(host, "pending");

        host.SetMode("close");
        await host.UntilAsync(async () => await ReadStatus(host) == Voided,
            "the confirmed close released the pending void");
        Assert.Equal(0, host.Outside("SELECT COUNT(*) FROM payments WHERE status = 'captured'"));
        Assert.Equal(0, host.Outside("SELECT COUNT(*) FROM access"));
    }

    [Fact]
    public async Task A_stale_webhook_cannot_settle_and_duplicate_webhooks_create_one_entitlement()
    {
        await using var host = new BillingProcess(output);
        host.SetMode("lost-paid");
        await host.StartAsync();

        await IssueAndRequestVoid(host, "captured");

        Assert.Equal("sent", (await host.SendAsync("webhook inv stale")).GetString());
        Assert.Equal("VoidPending", (await ReadStatus(host)).Invoice);
        Assert.Equal("sent", (await host.SendAsync("webhook inv")).GetString());
        Assert.Equal("sent", (await host.SendAsync("webhook inv")).GetString());

        await AssertPaidSettlement(host);
    }

    [Fact]
    public async Task A_lost_capture_reply_recovers_after_process_death_without_a_client_command()
    {
        await using var host = new BillingProcess(output);
        host.SetMode("lost-paid");
        await host.StartAsync();

        await IssueAndRequestVoid(host, "captured");

        await host.KillAsync();
        host.SetMode("reveal");
        await host.StartAsync();

        // AssertPaidSettlement observes the external entitlement before it sends a status query.
        await AssertPaidSettlement(host);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_held_void_survives_an_interrupted_begin_ask(bool beginWasApplied)
    {
        await using var host = new BillingProcess(output);
        var fault = beginWasApplied ? "lose-begin-reply" : "lose-begin-command";
        host.SetMarker(fault);
        host.SetMode("unknown");
        await host.StartAsync();

        await Issue(host);
        if (beginWasApplied)
            await host.UntilAsync(() => host.Outside("""
                SELECT COUNT(*) FROM payments WHERE attempt = 'inv-1' AND status = 'pending'
                """) == 1, "the intent applied BeginCharge and started the processor attempt");

        var beginning = new BillingStatus("Collecting", beginWasApplied ? "Confirming" : "Missing", "Beginning");
        await host.UntilAsync(async () => await ReadStatus(host) == beginning,
            "the workflow is waiting for the begin reply");
        Assert.Equal("PendingProcessorOutcome", (await host.SendAsync("void inv")).GetString());
        await host.UntilAsync(() => WorkflowWrites(host, "durable-wf-held-v1") == 1,
            "the workflow journaled the void while the begin ask had no reply");
        Assert.Equal(0, WorkflowWrites(host, "durable-wf-fact-v1"));

        await host.KillAsync();
        if (!beginWasApplied)
            host.SetMarker(fault, present: false); // A retry would reach the processor.

        host.SetMode("close");
        await host.StartAsync();
        await host.UntilAsync(async () => await ReadStatus(host) == Voided,
            "the restarted workflow settled the held void");
        var expectedAttempts = beginWasApplied ? 1 : 0;
        Assert.Equal(expectedAttempts, host.Outside("""
            SELECT COUNT(*) FROM payments WHERE attempt = 'inv-1' AND status = 'closed'
            """));
        Assert.Equal(expectedAttempts, host.Outside("SELECT COUNT(*) FROM payments"));
        if (!beginWasApplied)
            Assert.Equal(0, CallCount(host, "confirm"));
        Assert.Equal(0, host.Outside("SELECT COUNT(*) FROM access"));
    }

    [Fact]
    public async Task A_pending_grant_keeps_its_delivery_identity_policy_and_attempt_after_pruning_and_restart()
    {
        await using var host = new BillingProcess(output);
        host.SetMarker("prune");
        host.SetMode("lost-grant");
        await host.StartAsync();

        await Issue(host);
        await host.UntilAsync(() => host.Outside("SELECT COUNT(*) FROM grant_calls") >= 3,
            "the service grant retried after losing its acknowledgment");
        var sequence = host.Outside("SELECT MIN(seq) FROM grant_calls");
        await host.UntilAsync(() => host.Journal("""
            SELECT COUNT(*) FROM journal
              WHERE persistence_id = 'invoice-inv' AND sequence_number = $p0
            """, sequence) == 0, "the journal pruned the record that issued the pending grant");

        await host.KillAsync();
        var oldAttempt = host.Outside("SELECT MAX(attempt) FROM grant_calls");
        host.SetMarker("single-grant-attempt");
        await host.StartAsync();

        // The grant still loses acknowledgments. Two more attempts prove the pending delivery kept its saved policy.
        await host.UntilAsync(() => host.Outside("SELECT MAX(attempt) FROM grant_calls") >= oldAttempt + 2,
            "the saved retry policy survived pruning and restart");
        var beforeAcknowledgment = host.Journal("""
            SELECT MAX(sequence_number) FROM journal WHERE persistence_id = 'invoice-inv'
            """);
        host.SetMode("normal");

        await host.UntilAsync(() => host.Journal("""
            SELECT COUNT(*) FROM journal WHERE persistence_id = 'invoice-inv'
              AND sequence_number > $p0 AND manifest = 'durable-effect-acknowledged-v1'
            """, beforeAcknowledgment) > 0, "the recovered grant was acknowledged");
        Assert.Equal(1, host.Outside("SELECT COUNT(DISTINCT delivery) FROM grant_calls"));
        Assert.Equal(1, host.Outside("""
            SELECT COUNT(*) FROM access WHERE invoice = 'inv' AND paid_through = '2027-01-01'
            """));
        await host.UntilAsync(async () => (await ReadStatus(host)).Workflow == "Paid",
            "the collection workflow finished paid");
    }

    private static async Task Issue(BillingProcess host) =>
        Assert.True((await host.SendAsync("issue inv")).GetProperty("IssuanceAccepted").GetBoolean());

    private static async Task IssueAgainstUnavailableRow(BillingProcess host)
    {
        await Issue(host);
        await host.UntilAsync(() => CallCount(host, "write-row") > 0,
            "the unavailable invoice row was attempted");
        Assert.Equal(new BillingStatus("Issued", "Missing", "NotStarted"), await ReadStatus(host));
        Assert.Equal(0, CallCount(host, "confirm"));
    }

    private static async Task IssueAndRequestVoid(BillingProcess host, string processorStatus)
    {
        await Issue(host);
        await host.UntilAsync(() => host.Outside("SELECT COUNT(*) FROM payments WHERE status = $p0",
            processorStatus) == 1, $"the processor independently recorded {processorStatus}");
        Assert.Equal("PendingProcessorOutcome", (await host.SendAsync("void inv")).GetString());
        Assert.Equal("Refused", (await host.SendAsync("void inv wrong-attempt")).GetString());
        await host.UntilAsync(async () => (await ReadStatus(host)).Workflow == "Settling",
            "the stop request was acknowledged");
        Assert.Equal("VoidPending", (await ReadStatus(host)).Invoice);
        Assert.Equal(0, host.Outside("SELECT COUNT(*) FROM access"));
    }

    private static async Task AssertPaidSettlement(BillingProcess host)
    {
        await host.UntilAsync(() => host.Outside("""
            SELECT COUNT(*) FROM access WHERE invoice = 'inv' AND attempt = 'inv-1' AND paid_through = '2027-01-01'
            """) == 1, "paid service was delivered without a status query");
        await host.UntilAsync(async () => await ReadStatus(host) == Paid, "all participants settled paid");
        Assert.Equal(1, host.Outside("SELECT COUNT(*) FROM payments WHERE status = 'captured' AND cents = 4900"));
        Assert.Equal(1, host.Outside("SELECT COUNT(*) FROM access"));
    }

    private static async Task<BillingStatus> ReadStatus(BillingProcess host)
    {
        var status = await host.SendAsync("status inv");
        return new BillingStatus(status.GetProperty("invoice").GetString()!, status.GetProperty("intent").GetString()!,
            status.GetProperty("flow").GetString()!);
    }

    private static long CallCount(BillingProcess host, string operation) =>
        host.Outside("SELECT COUNT(*) FROM calls WHERE operation = $p0", operation);

    private static long WorkflowWrites(BillingProcess host, string caseManifest) => host.Journal("""
        SELECT COUNT(*) FROM journal WHERE persistence_id = 'card-collection-inv'
          AND manifest = 'durable-wf-event-v1' AND instr(message, $p0) > 0
        """, Encoding.ASCII.GetBytes(caseManifest)); // The case manifest is inside the stored union.

    private sealed record BillingStatus(string Invoice, string Intent, string Workflow);
}
