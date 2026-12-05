using System.Diagnostics;
using System.Text.Json;
using System.Threading.Channels;
using Microsoft.Data.Sqlite;
using Xunit;

namespace RenewalBilling.Tests;

internal sealed class BillingProcess(ITestOutputHelper output) : IAsyncDisposable
{
    private readonly DirectoryInfo _directory = Directory.CreateTempSubdirectory("renewal-billing-");
    private Process? _process;
    private ChannelReader<string>? _replies;
    private static CancellationToken Cancellation => TestContext.Current.CancellationToken;

    public void SetMode(string mode)
    {
        var path = Path.Combine(_directory.FullName, "mode");
        File.WriteAllText(path + ".next", mode);
        File.Move(path + ".next", path, overwrite: true);
    }

    public void SetMarker(string name, bool present = true)
    {
        var path = Path.Combine(_directory.FullName, name);
        if (present) File.WriteAllText(path, "");
        else File.Delete(path);
    }

    public async Task StartAsync()
    {
        var start = new ProcessStartInfo(Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") ?? "dotnet")
        {
            UseShellExecute = false, RedirectStandardInput = true,
            RedirectStandardOutput = true, RedirectStandardError = true,
            ArgumentList = { typeof(Bill).Assembly.Location, _directory.FullName }
        };
        var replies = Channel.CreateUnbounded<string>();
        var process = new Process { StartInfo = start };
        process.OutputDataReceived += (_, line) =>
        {
            if (line.Data is null) replies.Writer.TryComplete();
            else if (line.Data.StartsWith('@')) replies.Writer.TryWrite(line.Data[1..]);
            else output.WriteLine(line.Data);
        };
        process.ErrorDataReceived += (_, line) => { if (line.Data is { } error) output.WriteLine(error); };
        process.Start();
        _process = process;
        _replies = replies.Reader;
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();
        Assert.Equal("ready", await ReadReplyAsync());
    }

    public async Task<JsonElement> SendAsync(string command)
    {
        await _process!.StandardInput.WriteLineAsync(command.AsMemory(), Cancellation);
        var reply = JsonSerializer.Deserialize<JsonElement>(await ReadReplyAsync());
        if (reply.ValueKind == JsonValueKind.Object && reply.TryGetProperty("error", out var error))
            throw new InvalidOperationException($"Billing command '{command}' failed: {error}");
        return reply;
    }

    private Task<string> ReadReplyAsync() => _replies!.ReadAsync(Cancellation).AsTask()
        .WaitAsync(TimeSpan.FromSeconds(30), Cancellation);

    public long Outside(string sql, params object[] parameters) => Scalar("outside.db", sql, parameters);
    public long Journal(string sql, params object[] parameters) => Scalar("actors.db", sql, parameters);

    private long Scalar(string file, string sql, object[] parameters)
    {
        using var db = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = Path.Combine(_directory.FullName, file), Mode = SqliteOpenMode.ReadOnly, Pooling = false
        }.ToString());
        db.Open();
        using var query = db.CreateCommand();
        query.CommandText = sql;
        for (var i = 0; i < parameters.Length; i++)
            query.Parameters.AddWithValue($"$p{i}", parameters[i]);
        return Convert.ToInt64(query.ExecuteScalar());
    }

    public Task UntilAsync(Func<bool> condition, string description) =>
        UntilAsync(() => Task.FromResult(condition()), description);

    public async Task UntilAsync(Func<Task<bool>> condition, string description)
    {
        var elapsed = Stopwatch.StartNew();
        while (!await condition())
        {
            if (_process!.HasExited || elapsed.Elapsed > TimeSpan.FromSeconds(60))
                throw new InvalidOperationException($"Billing host did not reach '{description}'.");
            await Task.Delay(100, Cancellation);
        }
    }

    public async Task KillAsync()
    {
        if (_process is not { } process) return;
        if (!process.HasExited) process.Kill();
        await process.WaitForExitAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10));
        process.Dispose();
        _process = null;
    }

    public async ValueTask DisposeAsync()
    {
        await KillAsync();
        _directory.Delete(recursive: true);
    }
}
