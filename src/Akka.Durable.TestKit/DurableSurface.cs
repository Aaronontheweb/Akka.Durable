using System.Reflection;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.RegularExpressions;
using Akka.Hosting;

namespace Akka.Durable.TestKit;

/// <summary>Generates and verifies an approval file for the stored names used by a Durable application.</summary>
public static class DurableSurface
{
    // Keep CLR identifiers and pins readable in the approval file. JSON still escapes quotes and control characters.
    private static readonly JsonSerializerOptions Names = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };
    private const string RetiredPrefix = "retired:";
    private const string ReasonPlaceholder = "<reason>";
    private static readonly Regex Retirement = new(
        "^retired:[ \\t]+(?<name>\"(?:\\\\.|[^\"\\\\])*\"|[^\"\\s]+)[ \\t]+(?<signature>.+?)[ \\t]+#[ \\t]*(?<reason>.*)$");
    /// <summary>Reads compiled methods from the configured entities, workflows and application assemblies.</summary>
    public static string Generate(AkkaConfigurationBuilder application, params Assembly[] additionalAssemblies) =>
        Discover(application, additionalAssemblies).Text;

    /// <summary>
    /// Checks that approved names and signatures still exist. Writes the current surface to
    /// <c>&lt;approvedPath&gt;.received</c> when the text differs, including when it only adds entries.
    /// </summary>
    public static void Verify(AkkaConfigurationBuilder application, string approvedPath, bool requireExplicitNames = true,
        params Assembly[] additionalAssemblies) =>
        Verify(application, approvedPath, [], requireExplicitNames, additionalAssemblies);

    /// <summary>
    /// Verifies the surface and checks that the approved file retains entries from a trusted earlier approval.
    /// Pass the path to the approved file from the target branch or the last release.
    /// </summary>
    public static void Verify(AkkaConfigurationBuilder application, string approvedPath, string previousApprovedPath,
        bool requireExplicitNames = true, params Assembly[] additionalAssemblies) =>
        Verify(application, approvedPath, File.ReadAllLines(previousApprovedPath), requireExplicitNames, additionalAssemblies);

    private static void Verify(AkkaConfigurationBuilder application, string approvedPath, string[] previousLines,
        bool requireExplicitNames, Assembly[] additionalAssemblies)
    {
        var current = Discover(application, additionalAssemblies);
        var received = approvedPath + ".received";
        var approved = File.Exists(approvedPath) ? File.ReadAllLines(approvedPath) : null;
        var lines = current.Text.Split('\n', StringSplitOptions.RemoveEmptyEntries);
        var problems = new List<string>();
        var retirements = ReadRetirements(approved ?? [], approvedPath, problems);
        var previousRetirements = ReadRetirements(previousLines, "previous approval", problems);
        var missing = MissingEntries(approved ?? [], lines).ToArray();
        var dropped = MissingEntries(previousLines, approved ?? []).ToArray();
        foreach (var line in missing)
        {
            problems.Add("- " + line);
            if (line.Split('\t') is [var kind, var name, _, var type, _] &&
                kind.StartsWith("entity ", StringComparison.Ordinal) && kind.EndsWith(" effect", StringComparison.Ordinal) &&
                !lines.Any(currentLine => currentLine.StartsWith($"{kind}\t{name}\t", StringComparison.Ordinal)))
                problems.Add($"If {type} is still used, restore its .Effect registration on the entity definition.");
        }
        foreach (var line in dropped)
            problems.Add($"The approved file dropped a previous entry: {line}");
        foreach (var (identity, line) in previousRetirements)
            if (!retirements.ContainsKey(identity))
                problems.Add($"The approved file dropped a previous retirement: {line}");

        var retiredByName = retirements.Keys.Concat(previousRetirements.Keys).ToLookup(entry => entry.Name, StringComparer.Ordinal);
        foreach (var identity in lines.Select(StoredIdentity).OfType<StoredEntry>())
            if (retiredByName[identity.Name].Any(entry => entry.Signature != identity.Signature))
                problems.Add($"Retired name '{identity.Name}' cannot be used with signature '{identity.Signature}'. Use a new stored name.");

        var candidate = lines.Concat(missing).Concat(dropped)
            .Concat((approved ?? []).Where(IsRetirement)).Concat(previousRetirements.Where(pair => !retirements.ContainsKey(pair.Key)).Select(pair => pair.Value))
            .Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToArray();
        var differs = approved is null || !candidate.SequenceEqual(approved, StringComparer.Ordinal);
        if (differs)
            File.WriteAllText(received, string.Concat(candidate.Select(line => line + "\n")));
        else if (File.Exists(received))
            File.Delete(received);

        if (requireExplicitNames)
        {
            problems.AddRange(current.NamingProblems);
            problems.AddRange(current.Unresolved.Select(site =>
                $"Use a direct workflow service-call expression at {site}, then add [Durable(\"name\")]."));
        }
        problems.AddRange(current.Skipped);
        if (approved is not null && problems.Count == 0)
            return;

        var added = lines.Except(approved ?? [], StringComparer.Ordinal);
        var proposedRetirements = missing.Concat(dropped).Select(StoredIdentity).OfType<StoredEntry>()
            .Distinct().Select(entry => $"retired: {JsonSerializer.Serialize(entry.Name, Names)} {entry.Signature} # {ReasonPlaceholder}")
            .ToArray();
        if (proposedRetirements.Length > 0)
            problems.AddRange(["For a deliberate break, replace the old rows with these lines and supply a reason:", .. proposedRetirements]);
        throw new DurableTestException(
            $"Durable surface verification failed for '{approvedPath}'." + Environment.NewLine +
            (approved is null ? "The approved file is missing." + Environment.NewLine : "") +
            string.Join(Environment.NewLine, problems.Concat(added.Select(line => "+ " + line))) + Environment.NewLine +
            (differs ? $"Review '{received}'." : ""));

        IEnumerable<string> MissingEntries(string[] before, string[] after)
        {
            var keys = after.Where(line => StoredIdentity(line) is not null).Select(CompatibilityKey).ToHashSet(StringComparer.Ordinal);
            return before.Where(line => StoredIdentity(line) is { } identity &&
                !keys.Contains(CompatibilityKey(line)) && !retirements.ContainsKey(identity));
        }
    }

    private static bool IsRetirement(string line) => line.StartsWith(RetiredPrefix, StringComparison.Ordinal);

    private static Dictionary<StoredEntry, string> ReadRetirements(string[] lines, string path, List<string> problems)
    {
        var result = new Dictionary<StoredEntry, string>();
        foreach (var line in lines.Where(IsRetirement))
        {
            var match = Retirement.Match(line);
            if (match.Success && match.Groups["reason"].Value.Trim() is { Length: > 0 } reason && reason != ReasonPlaceholder &&
                ReadName(match.Groups["name"].Value) is { } name && !string.IsNullOrWhiteSpace(name) &&
                match.Groups["signature"].Value.Trim() is { Length: > 0 } signature)
            {
                result.TryAdd(new StoredEntry(name, signature), line);
                continue;
            }
            problems.Add($"Invalid retirement in '{path}': {line}. Provide a stored name, signature and non-empty reason.");
        }
        return result;
    }

    private static StoredEntry? StoredIdentity(string line) =>
        line.Split('\t') is [_, var name, _, _, var signature] && ReadName(name) is { } storedName
            ? new StoredEntry(storedName, signature)
            : null;

    private static string? ReadName(string text)
    {
        if (!text.StartsWith('"')) return text;
        try
        {
            return JsonSerializer.Deserialize<string>(text);
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private sealed record StoredEntry(string Name, string Signature);

    private static string CompatibilityKey(string line)
    {
        // An explicit name allows the declaring method or type to move. Its signature still has to match.
        var columns = line.Split('\t');
        return columns.Length == 5 && columns[2] == "explicit"
            ? string.Join('\t', columns[0], columns[1], columns[2], columns[4])
            : line;
    }

    private static Surface Discover(AkkaConfigurationBuilder application, Assembly[] additionalAssemblies)
    {
        var sources = DurableEntityHostingExtensions.GetSurfaceSources(application)
            ?? throw new ArgumentException("Configure at least one durable entity or workflow before checking its surface.", nameof(application));
        var assemblies = sources.Containers.Concat(sources.Workflows.Values.Select(workflow => workflow.Implementation))
            .Select(type => type.Assembly).Concat(additionalAssemblies).ToHashSet();
        var rows = new SortedSet<string>(StringComparer.Ordinal);
        var namingProblems = new SortedSet<string>(StringComparer.Ordinal);
        var unresolved = new SortedSet<string>(StringComparer.Ordinal);
        var skipped = new SortedSet<string>(StringComparer.Ordinal);

        void AddMethod(string kind, MethodInfo method, Type service)
        {
            var explicitlyNamed = method.IsDefined(typeof(DurableAttribute), inherit: false);
            var name = WorkNames.Operation(service, method);
            if (!explicitlyNamed) namingProblems.Add($"Add [Durable(\"name\")] to {Display(method)}.");
            if (method.DeclaringType is { } owner) assemblies.Add(owner.Assembly);
            rows.Add(Row(kind, name, explicitlyNamed ? "explicit" : "CLR", Display(method),
                WorkflowCallRuntime.Signature(method, pinned: true)));
        }

        void Scan(MethodInfo run, string workflow)
        {
            var scanner = new DurableCallSites(assemblies,
                (method, service) =>
                {
                    AddMethod("operation", method, service);
                    AddMethod($"workflow {JsonSerializer.Serialize(workflow, Names)} operation", method, service);
                },
                site => unresolved.Add(site));
            scanner.Scan([run]);
        }

        try
        {
            DurableEntityHostingExtensions.CheckEffectRegistrations(sources.Entities.Select(entry =>
                (entry.Key, entry.Value.CheckRegistrations(null))));
        }
        catch (InvalidOperationException failure)
        {
            throw new DurableTestException(failure.Message);
        }
        foreach (var (entity, surface) in sources.Entities)
        foreach (var (effect, hasAnswer) in surface.Effects)
        {
            if (!effect.HasExplicitManifest) namingProblems.Add(EffectNames.MissingManifest(effect.EffectType));
            var answer = hasAnswer ? surface.OutcomeType : null;
            var gaveUp = effect.HasGiveUp ? surface.OutcomeType : null;
            rows.Add(Row($"entity {JsonSerializer.Serialize(entity, Names)} effect", effect.Manifest,
                effect.HasExplicitManifest ? "explicit" : "CLR", effect.EffectType.FullName!,
                $"answer={answer?.FullName ?? "-"}; gaveUp={gaveUp?.FullName ?? "-"}"));
        }

        foreach (var (name, (engine, manifestFor)) in sources.StepWorkflows)
        {
            rows.Add(Row("step workflow", name, "explicit", "-", "-"));
            foreach (var (kind, payload) in engine.Surface)
            {
                var manifest = manifestFor(payload);
                if (manifest is null || !manifest.EndsWith("-v1", StringComparison.Ordinal))
                    namingProblems.Add($"Step workflow [{name}] {kind} {payload.Name} needs an explicit manifest ending in -v1.");
                rows.Add(Row($"step workflow {JsonSerializer.Serialize(name, Names)} {kind}",
                    manifest ?? payload.FullName!, manifest is null ? "CLR" : "explicit", payload.FullName!, "-"));
            }
        }

        foreach (var (name, (implementation, hasExplicitName)) in sources.Workflows)
        {
            if (!hasExplicitName)
                namingProblems.Add($"Pass a stable name to Define for workflow {implementation.FullName}.");
            var methods = implementation.GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance);
            var run = methods.FirstOrDefault(method => method.Name == "Run" &&
                method.GetParameters() is [_, var context] && DurableCallSites.IsFSharpContext(context.ParameterType))
                ?? methods.Single(method => method.Name == "Run" &&
                    method.GetBaseDefinition().DeclaringType is { IsGenericType: true } parent &&
                    parent.GetGenericTypeDefinition() == typeof(WorkflowBase<,,>));
            rows.Add(Row("workflow", name, hasExplicitName ? "explicit" : "CLR",
                Display(run), WorkflowCallRuntime.Signature(run, pinned: true)));
            Scan(run, name);
        }

        if (sources.Workflows.Count > 0)
        {
            foreach (var type in sources.Containers)
            foreach (var method in DurableSurfaceMethods.PinnedMethods(type, ReportSkipped))
                AddMethod("operation", method, type);

            foreach (var assembly in additionalAssemblies.Distinct())
            foreach (var method in DurableSurfaceMethods.PinnedMethods(assembly, ReportSkipped))
                AddMethod("operation", method, method.DeclaringType!);
        }

        void ReportSkipped(string source, Exception failure) =>
            skipped.Add($"Skipped {source}, which may hide a stored workflow name. {failure.Message}");

        rows.UnionWith(unresolved.Select(site => "unresolved: " + site));
        rows.UnionWith(skipped.Select(site => "unresolved: " + site));
        return new Surface(string.Concat(rows.Select(row => row + "\n")), namingProblems, unresolved, skipped);
    }

    private static string Row(string kind, string name, string source, string method, string signature) =>
        string.Join('\t', kind, JsonSerializer.Serialize(name, Names), source, method, signature);

    internal static string Display(MethodBase method) =>
        $"{method.DeclaringType?.FullName}.{method.Name}";

    private sealed record Surface(string Text, SortedSet<string> NamingProblems, SortedSet<string> Unresolved,
        SortedSet<string> Skipped);
}
