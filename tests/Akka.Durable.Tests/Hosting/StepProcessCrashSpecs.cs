using System.Diagnostics;
using Akka.Durable.CrashHost;
using Xunit;

namespace Akka.Durable.Tests.Hosting;

public sealed class StepProcessCrashSpecs : IDisposable
{
    private readonly DirectoryInfo _scratch = Directory.CreateTempSubdirectory("durable-process-crash-");
    private string Database => Path.Combine(_scratch.FullName, "journal.db");
    private string Calls => Path.Combine(_scratch.FullName, "calls");

    [Theory]
    [InlineData(false, 2)]
    [InlineData(true, 1)]
    public async Task A_new_process_recovers_the_step_work_and_the_entity_reply(bool committed, int attempts)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        using (var writer = await CrashProcess.Start(Database, Calls, committed ? "normal" : "block-provider", ct))
        {
            Assert.Equal("Started", await writer.Send("start", ct));
            Assert.Equal("called", await writer.Send("provider-called", ct));
            if (committed)
                Assert.Equal("Charged", await writer.Send("charged", ct));
            else
                Assert.Equal("Accepted", await writer.Send("signal", ct));
            await writer.Kill(ct);
        }

        using (var reader = await CrashProcess.Start(Database, Calls, "normal", ct))
        {
            Assert.Equal("Charged", await reader.Send("charged", ct));
            if (!committed) Assert.Equal("Duplicate", await reader.Send("signal", ct));
            Assert.Equal("Accepted", await reader.Send("new-signal", ct));
            Assert.Equal("paid/approved", await reader.Send("outcome", ct));
            Assert.Equal("1", await reader.Send("entity-replies", ct));
            var deliveries = await File.ReadAllLinesAsync(Calls, ct);
            Assert.Equal(attempts, deliveries.Length);
            Assert.Single(deliveries.Distinct(StringComparer.Ordinal));
            await reader.Stop(ct);
        }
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
            settings.ArgumentList.Add(Path.ChangeExtension(typeof(StepProcessCrashSpecs).Assembly.Location, ".runtimeconfig.json"));
            settings.ArgumentList.Add("--depsfile");
            settings.ArgumentList.Add(Path.ChangeExtension(typeof(StepProcessCrashSpecs).Assembly.Location, ".deps.json"));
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
