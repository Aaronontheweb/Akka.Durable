using Microsoft.Data.Sqlite;

namespace Akka.Durable.TestKit;

/// <summary>Saves and replays an offline SQLite journal across application builds.</summary>
public static class JournalFixture
{
    /// <summary>
    /// Runs the old writer against a new database and saves the closed journal at <paramref name="fixture"/>.
    /// The writer owns its host. Have it assert that the intended work is pending and stop it before returning.
    /// </summary>
    public static async Task CaptureAsync(string fixture, Func<string, CancellationToken, Task> write,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(fixture);
        ArgumentNullException.ThrowIfNull(write);
        var scratch = Directory.CreateTempSubdirectory("durable-journal-writer-");
        try
        {
            var journal = Path.Combine(scratch.FullName, "journal.db");
            await RunAndReleaseConnectionsAsync(write, journal, cancellationToken).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            if (File.Exists(journal + "-wal"))
                throw new InvalidOperationException("Close all SQLite connections and checkpoint the journal before capturing it.");
            File.Copy(journal, fixture);
        }
        finally
        {
            scratch.Delete(recursive: true);
        }
    }

    /// <summary>
    /// Runs the new reader against a disposable copy. Bind its read event adapters in the host that the callback starts.
    /// </summary>
    public static async Task RecoverAsync(string fixture, Func<string, CancellationToken, Task> read,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(fixture);
        ArgumentNullException.ThrowIfNull(read);
        var scratch = Directory.CreateTempSubdirectory("durable-journal-reader-");
        try
        {
            var journal = Path.Combine(scratch.FullName, "journal.db");
            File.Copy(fixture, journal);
            await RunAndReleaseConnectionsAsync(read, journal, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            scratch.Delete(recursive: true);
        }
    }

    private static async Task RunAndReleaseConnectionsAsync(Func<string, CancellationToken, Task> useJournal,
        string journal, CancellationToken cancellationToken)
    {
        try
        {
            await useJournal(journal, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            // The callback receives a path and can open it with any connection string. The pool is keyed by the full string.
            SqliteConnection.ClearAllPools();
        }
    }
}
