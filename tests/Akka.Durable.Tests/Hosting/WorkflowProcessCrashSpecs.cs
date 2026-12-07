using System.Diagnostics;
using System.Globalization;
using Akka.Durable.CrashHost;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class WorkflowProcessCrashSpecs : IDisposable
{
    private readonly DirectoryInfo _scratch = Directory.CreateTempSubdirectory("durable-process-crash-");
    private string Database => Path.Combine(_scratch.FullName, "journal.db");
    private string Calls => Path.Combine(_scratch.FullName, "calls");

    [Theory]
    [InlineData("before-answer", 2)]
    [InlineData("after-answer", 1)]
    [InlineData("signal-in-inbox", 2)]
    public async Task A_new_process_recovers_call_and_signal_progress(string crashPoint, int providerAttempts)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        using (var writer = await CrashProcess.Start(Database, Calls, crashPoint == "after-answer" ? "normal" : "block-provider", ct))
        {
            Assert.Equal("Started", await writer.Send("start", ct));
            Assert.Equal("called", await writer.Send("provider-called", ct));
            if (crashPoint == "after-answer") Assert.Equal("1", await writer.Send("wait-signal", ct));
            if (crashPoint == "signal-in-inbox")
            {
                Assert.Equal("Accepted", await writer.Send("signal", ct));
                Assert.Equal("0", await writer.Send("consumed-signals", ct));
            }
            await writer.Kill(ct);
        }

        using var reader = await CrashProcess.Start(Database, Calls, "normal", ct);
        if (crashPoint != "signal-in-inbox") Assert.Equal("Accepted", await reader.Send("signal", ct));
        Assert.Equal("paid/approved", await reader.Send("outcome", ct));
        Assert.Equal("1", await reader.Send("consumed-signals", ct));
        Assert.Equal("1", await reader.Send("entity-replies", ct));
        Assert.Equal("1", await reader.Send("root-outcomes", ct));
        var deliveries = await File.ReadAllLinesAsync(Calls, ct);
        Assert.Equal(providerAttempts, deliveries.Length);
        Assert.Single(deliveries.Distinct(StringComparer.Ordinal));
        await reader.Stop(ct);
    }

    [Fact]
    public async Task A_new_process_redelivers_a_child_outcome_that_was_in_flight_at_the_kill()
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        using (var writer = await CrashProcess.Start(Database, Calls, "block-child", ct))
        {
            Assert.Equal("Started", await writer.Send("start-parent", ct));
            Assert.Equal("1", await writer.Send("wait-child", ct));
            Assert.Equal("Accepted", await writer.Send("finish-child", ct));
            await WaitForDelivery(Calls + ".child-delivery", ct);
            await writer.Kill(ct);
        }

        using var reader = await CrashProcess.Start(Database, Calls, "normal", ct);
        Assert.Equal("Finished", await reader.Send("resume-child-outbox", ct));
        Assert.Equal("child-paid", await reader.Send("parent-outcome", ct));
        Assert.Equal("1", await reader.Send("entity-replies", ct));
        Assert.Equal("1", await reader.Send("child-answers", ct));
        Assert.Equal("1", await reader.Send("parent-outcomes", ct));
        Assert.Equal("1", await reader.Send("child-outcomes", ct));
        Assert.False(File.Exists(Calls));
        await reader.Stop(ct);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_signal_stops_a_call_once_across_a_process_kill_on_either_side_of_the_wait_answer(bool committed)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        var mode = committed ? "block-provider" : "before-race-answer";
        using (var writer = await CrashProcess.Start(Database, Calls, mode, ct))
        {
            Assert.Equal("Started", await writer.Send("start-race", ct));
            Assert.Equal("called", await writer.Send("provider-called", ct));
            if (committed)
            {
                Assert.Equal("Accepted", await writer.Send("stop-race", ct));
                Assert.Equal("Signal", await writer.Send("race-step", ct));
            }
            else
            {
                await writer.Write("stop-race", ct);
                await WaitForDelivery(Calls + ".race-answer", ct);
            }
            await writer.Kill(ct);
        }

        using var reader = await CrashProcess.Start(Database, Calls, "normal", ct);
        Assert.Equal("Signal", await reader.Send("race-step", ct));
        Assert.Equal("Duplicate", await reader.Send("stop-race", ct));
        Assert.Equal("Accepted", await reader.Send("finish-race", ct));
        Assert.Equal("stop/reviewed", await reader.Send("race-outcome", ct));
        Assert.Equal("1", await reader.Send("race-outcomes", ct));
        Assert.Single(await File.ReadAllLinesAsync(Calls, ct));
        await reader.Stop(ct);
    }

    [Fact]
    public async Task Killing_the_last_bounded_attempt_gives_up_once_with_the_attempt_count_and_last_error()
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        using (var writer = await CrashProcess.Start(Database, Calls, "block-final-retry", ct))
        {
            Assert.Equal("Started", await writer.Send("start-bounded", ct));
            Assert.Equal("called", await writer.Send("final-attempt-called", ct));
            Assert.Equal("0", await writer.Send("bounded-outcomes", ct));
            await writer.Kill(ct);
        }

        using var reader = await CrashProcess.Start(Database, Calls, "normal", ct);
        Assert.Equal("RetriesExhausted/2/provider unavailable", await reader.Send("bounded-outcome", ct));
        Assert.Equal("GaveUp", await reader.Send("bounded-history", ct));
        Assert.Equal("1", await reader.Send("bounded-outcomes", ct));
        var deliveries = await File.ReadAllLinesAsync(Calls, ct);
        Assert.Equal(2, deliveries.Length);
        Assert.Equal(deliveries[0], deliveries[1]);
        await reader.Stop(ct);
    }

    [Fact]
    public async Task A_deadline_that_passes_with_no_host_running_is_answered_on_recovery()
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        long dueTicks;
        using (var writer = await CrashProcess.Start(Database, Calls, "normal", ct))
        {
            dueTicks = long.Parse(await writer.Send("start-deadline", ct), CultureInfo.InvariantCulture);
            Assert.Equal("0", await writer.Send("deadline-outcomes", ct));
            await writer.Kill(ct);
            Assert.True(DateTimeOffset.UtcNow.UtcTicks < dueTicks, "The writer must exit before the deadline.");
        }

        var untilDue = new DateTimeOffset(dueTicks, TimeSpan.Zero).AddMilliseconds(50) - DateTimeOffset.UtcNow;
        if (untilDue > TimeSpan.Zero) await Task.Delay(untilDue, ct);
        Assert.True(DateTimeOffset.UtcNow.UtcTicks >= dueTicks, "The deadline must have passed before the reader starts.");

        using var reader = await CrashProcess.Start(Database, Calls, "normal", ct);
        Assert.Equal(dueTicks.ToString(CultureInfo.InvariantCulture), await reader.Send("deadline-outcome", ct));
        Assert.Equal("Deadline", await reader.Send("deadline-history", ct));
        Assert.Equal("1", await reader.Send("deadline-outcomes", ct));
        await reader.Stop(ct);
    }

    private static async Task WaitForDelivery(string marker, CancellationToken ct)
    {
        using var watcher = new FileSystemWatcher(Path.GetDirectoryName(marker)!, Path.GetFileName(marker));
        var observed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        watcher.Created += (_, _) => observed.TrySetResult();
        watcher.EnableRaisingEvents = true;
        if (!File.Exists(marker)) await observed.Task.WaitAsync(ct);
    }

    public void Dispose() => _scratch.Delete(recursive: true);

    private sealed class CrashProcess(Process process) : IDisposable
    {
        private readonly Task<string> _errors = process.StandardError.ReadToEndAsync();

        public static async Task<CrashProcess> Start(string database, string calls, string mode, CancellationToken ct)
        {
            var host = typeof(CrashWorkflow).Assembly.Location;
            var settings = new ProcessStartInfo(Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") ?? "dotnet")
            {
                RedirectStandardInput = true,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
            };
            settings.ArgumentList.Add("exec");
            settings.ArgumentList.Add("--runtimeconfig");
            settings.ArgumentList.Add(Path.ChangeExtension(typeof(WorkflowProcessCrashSpecs).Assembly.Location, ".runtimeconfig.json"));
            settings.ArgumentList.Add("--depsfile");
            settings.ArgumentList.Add(Path.ChangeExtension(typeof(WorkflowProcessCrashSpecs).Assembly.Location, ".deps.json"));
            foreach (var arg in new[] { host, database, calls, mode }) settings.ArgumentList.Add(arg);
            var child = new CrashProcess(Process.Start(settings)!);
            try
            {
                await child.Receive("READY", ct);
                return child;
            }
            catch
            {
                child.Dispose();
                throw;
            }
        }

        public async Task<string> Send(string command, CancellationToken ct)
        {
            await Write(command, ct);
            return await Receive("REPLY ", ct);
        }

        public Task Write(string command, CancellationToken ct) => process.StandardInput.WriteLineAsync(command.AsMemory(), ct);

        private async Task<string> Receive(string prefix, CancellationToken ct)
        {
            while (await process.StandardOutput.ReadLineAsync(ct) is { } line)
                if (line.StartsWith(prefix, StringComparison.Ordinal)) return line[prefix.Length..];
            throw new InvalidOperationException($"Crash host exited before {prefix}. {await _errors}");
        }

        public async Task Kill(CancellationToken ct)
        {
            process.Kill(entireProcessTree: true);
            await process.WaitForExitAsync(ct);
            Assert.NotEqual(0, process.ExitCode);
        }

        public async Task Stop(CancellationToken ct)
        {
            process.StandardInput.Close();
            var drain = process.StandardOutput.ReadToEndAsync(ct);
            await process.WaitForExitAsync(ct);
            await drain;
            Assert.Equal(0, process.ExitCode);
        }

        public void Dispose()
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
                process.WaitForExit();
            }
            process.Dispose();
        }
    }
}
