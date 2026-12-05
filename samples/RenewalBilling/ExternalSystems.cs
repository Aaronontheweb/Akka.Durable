using Akka.Durable;
using Microsoft.Data.Sqlite;

namespace RenewalBilling;

// Independent of the actor journal. The tables represent the invoice projection, processor, and entitlement service.
public sealed class ExternalSystems(string directory)
{
    // Allow the test driver to replace the mode file atomically while a Windows host is reading it.
    private string Mode
    {
        get
        {
            using var file = File.Open(Path.Combine(directory, "mode"), FileMode.Open, FileAccess.Read,
                FileShare.Read | FileShare.Delete);
            using var reader = new StreamReader(file);
            return reader.ReadToEnd().Trim();
        }
    }
    private SqliteConnection Open()
    {
        var db = new SqliteConnection($"Data Source={Path.Combine(directory, "outside.db")}");
        db.Open();
        return db;
    }

    public void Initialize()
    {
        using var db = Open();
        using var cmd = db.CreateCommand();
        cmd.CommandText = """
            CREATE TABLE IF NOT EXISTS invoice_rows(invoice TEXT PRIMARY KEY, attempt TEXT, cents INTEGER);
            CREATE TABLE IF NOT EXISTS payments(attempt TEXT PRIMARY KEY, invoice TEXT, cents INTEGER, status TEXT);
            CREATE TABLE IF NOT EXISTS access(invoice TEXT PRIMARY KEY, attempt TEXT, paid_through TEXT);
            CREATE TABLE IF NOT EXISTS calls(operation TEXT, invoice TEXT);
            CREATE TABLE IF NOT EXISTS grant_calls(delivery TEXT, seq INTEGER, attempt INTEGER);
            """;
        cmd.ExecuteNonQuery();
    }

    private static SqliteCommand Command(SqliteConnection db, string sql, Bill bill)
    {
        var cmd = db.CreateCommand();
        cmd.CommandText = sql;
        cmd.Parameters.AddWithValue("$invoice", bill.Invoice);
        cmd.Parameters.AddWithValue("$attempt", bill.Attempt);
        cmd.Parameters.AddWithValue("$cents", bill.Cents);
        cmd.Parameters.AddWithValue("$term", bill.PaidThrough);
        return cmd;
    }

    private static void Called(SqliteConnection db, Bill bill, string operation)
    {
        using var cmd = Command(db, "INSERT INTO calls VALUES ($operation, $invoice)", bill);
        cmd.Parameters.AddWithValue("$operation", operation);
        cmd.ExecuteNonQuery();
    }

    public void Write(WriteInvoiceRow row)
    {
        using var db = Open();
        Called(db, row.Bill, "write-row");
        if (Mode == "hold-row") throw new IOException("Row database unavailable.");
        using var cmd = Command(db, """
            INSERT OR IGNORE INTO invoice_rows VALUES ($invoice,$attempt,$cents);
            SELECT COUNT(*) FROM invoice_rows WHERE invoice=$invoice AND attempt=$attempt AND cents=$cents;
            """, row.Bill);
        if (Convert.ToInt32(cmd.ExecuteScalar()) != 1) throw new InvalidOperationException("Conflicting invoice row.");
    }

    public ProcessorResult Resolve(Bill bill, bool stop)
    {
        using var db = Open();
        Called(db, bill, stop ? "lookup-or-cancel" : "confirm");
        var mode = Mode;
        using var cmd = Command(db, """
            INSERT OR IGNORE INTO payments VALUES ($attempt,$invoice,$cents,'pending');
            UPDATE payments SET status=$terminal
                WHERE attempt=$attempt AND invoice=$invoice AND cents=$cents AND status='pending';
            SELECT status FROM payments WHERE attempt=$attempt AND invoice=$invoice AND cents=$cents;
            """, bill);
        var terminal = stop && mode == "close" ? "closed" :
            !stop && mode is "normal" or "lost-paid" or "lost-grant" ? "captured" : "pending";
        cmd.Parameters.AddWithValue("$terminal", terminal);
        var status = cmd.ExecuteScalar() as string ?? throw new InvalidOperationException("Conflicting payment attempt.");
        if (status == "pending" || mode == "lost-paid") throw new IOException("Processor outcome unavailable.");
        return new ProcessorResult(bill, status == "captured");
    }

    public void Grant(Bill bill, EffectDelivery delivery)
    {
        using var db = Open();
        Called(db, bill, "grant");
        using var cmd = Command(db, """
            INSERT OR IGNORE INTO access VALUES ($invoice,$attempt,$term);
            SELECT COUNT(*) FROM access WHERE invoice=$invoice AND attempt=$attempt AND paid_through=$term;
            """, bill);
        if (Convert.ToInt32(cmd.ExecuteScalar()) != 1) throw new InvalidOperationException("Conflicting paid term.");
        using var log = db.CreateCommand();
        log.CommandText = "INSERT INTO grant_calls VALUES ($delivery,$seq,$attempt)";
        log.Parameters.AddWithValue("$delivery", delivery.Id.Value);
        log.Parameters.AddWithValue("$seq", delivery.Id.Sequence);
        log.Parameters.AddWithValue("$attempt", delivery.Attempt);
        log.ExecuteNonQuery();
        if (Mode == "lost-grant") throw new IOException("Service was granted; its acknowledgment was lost.");
    }
}
