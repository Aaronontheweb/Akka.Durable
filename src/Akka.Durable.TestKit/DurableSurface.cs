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
    private static readonly Regex Retirement = new(
        "^retired:[ \\t]+(?<name>\"(?:\\\\.|[^\"\\\\])*\"|[^\"\\s]+)[ \\t]+(?<signature>.+?)[ \\t]+#[ \\t]*(?<reason>.*)$");
    /// <summary>Reads compiled methods from the configured entities, workflows and application assemblies.</summary>
    public static string Generate(AkkaConfigurationBuilder application, params Assembly[] additionalAssemblies) =>
        Discover(application, additionalAssemblies).Text;

    /// <summary>
    /// Checks that approved names and signatures still exist. Writes the current surface to
    /// <c>&lt;approvedPath&gt;.received</c> when the text differs, including when it only adds entries.
    /// </summary>
    public static void Verify(AkkaConfigurationBuilder application, string approvedPath, bool requireExplicitNames = false,
        params Assembly[] additionalAssemblies) =>
        Verify(application, approvedPath, [], requireExplicitNames, additionalAssemblies);

    /// <summary>
    /// Verifies the surface and checks that the approved file retains entries from a trusted earlier approval.
    /// Pass the path to the approved file from the target branch or the last release.
    /// </summary>
    public static void Verify(AkkaConfigurationBuilder application, string approvedPath, string previousApprovedPath,
        bool requireExplicitNames = false, params Assembly[] additionalAssemblies) =>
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
            problems.Add("- " + line);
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
                $"Use a direct service-call expression or named static continuation at {site}, then add [Durable(\"name\")]."));
        }
        if (approved is not null && problems.Count == 0)
            return;

        var added = lines.Except(approved ?? [], StringComparer.Ordinal);
        throw new InvalidOperationException(
            $"Durable surface verification failed for '{approvedPath}'." + Environment.NewLine +
            (approved is null ? "The approved file is missing." + Environment.NewLine : "") +
            string.Join(Environment.NewLine, problems.Concat(added.Select(line => "+ " + line))) + Environment.NewLine +
            (differs ? $"Review '{received}'. " : "") +
            "To approve a deliberate break, replace the old entry with 'retired: <name> <signature> # <reason>'.");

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
            if (match.Success && !string.IsNullOrWhiteSpace(match.Groups["reason"].Value) &&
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
        return columns.Length == 5 && (columns[2] == "explicit" || columns[0] == "step")
            ? string.Join('\t', columns[0], columns[1], columns[2], columns[4])
            : line;
    }

    private static Surface Discover(AkkaConfigurationBuilder application, Assembly[] additionalAssemblies)
    {
        var sources = DurableEntityHostingExtensions.GetWorkMethodSources(application)
            ?? throw new ArgumentException("Configure at least one durable entity or workflow before checking its surface.", nameof(application));
        var assemblies = sources.EntityTypes.Concat(sources.Containers)
            .Concat(sources.Workflows.Values.Select(workflow => workflow.Implementation))
            .Select(type => type.Assembly).Concat(additionalAssemblies).ToHashSet();
        var rows = new SortedSet<string>(StringComparer.Ordinal);
        var namingProblems = new SortedSet<string>(StringComparer.Ordinal);
        var unresolved = new SortedSet<string>(StringComparer.Ordinal);

        void AddMethod(string kind, MethodInfo method, Type? service)
        {
            var explicitlyNamed = method.IsDefined(typeof(DurableAttribute), inherit: false);
            var name = service is null ? WorkNames.Continuation(method) : WorkNames.Operation(service, method);
            if (!explicitlyNamed) namingProblems.Add($"Add [Durable(\"name\")] to {Display(method)}.");
            if (method.DeclaringType is { } owner) assemblies.Add(owner.Assembly);
            rows.Add(Row(kind, name, explicitlyNamed ? "explicit" : "CLR", Display(method),
                WorkRuntime.Signature(method, pinned: true)));
        }

        void Scan(IEnumerable<MethodBase> roots, string? workflow)
        {
            var scanner = new DurableCallSites(assemblies,
                (method, service) =>
                {
                    var kind = service is null ? "continuation" : "operation";
                    AddMethod(kind, method, service);
                    if (workflow is not null) AddMethod($"workflow {JsonSerializer.Serialize(workflow, Names)} {kind}", method, service);
                },
                site => unresolved.Add(site));
            scanner.Scan(roots);
        }

        Scan(sources.EntityMethods, null);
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
                Display(run), WorkRuntime.Signature(run, pinned: true)));
            Scan([run], name);
        }

        foreach (var (flow, surface) in sources.StepFlows)
        foreach (var step in surface())
        {
            var explicitlyNamed = step.Step.IsDefined(typeof(DurableAttribute), inherit: false);
            if (!explicitlyNamed) namingProblems.Add($"Add [Durable(\"name\")] to {Display(step.Step)}.");
            if (step.Step.DeclaringType is { } owner) assemblies.Add(owner.Assembly);
            var operation = step.Operation is { } operationMethod ? WorkNames.Operation(step.Service!, operationMethod) : "wait";
            var answer = step.Answer is { } answerType ? WorkRuntime.TypeName(answerType, pinned: true) : "void";
            rows.Add(Row("step", $"{Uri.EscapeDataString(flow)}/{Uri.EscapeDataString(step.Name)}", explicitlyNamed ? "explicit" : "CLR",
                $"{Display(step.Step)} [{JsonSerializer.Serialize(operation, Names)}]",
                step.Operation is null ? "wait answer void" : $"call answer {answer}"));
            if (step.Operation is { } method) AddMethod("operation", method, step.Service);
        }

        foreach (var assembly in assemblies.ToArray())
        foreach (var type in assembly.GetTypes())
        foreach (var method in type.GetMethods(BindingFlags.Public | BindingFlags.NonPublic |
                     BindingFlags.Static | BindingFlags.Instance | BindingFlags.DeclaredOnly))
        {
            if (!Steps.StepSurface.IsStepMethod(method) && method.IsDefined(typeof(DurableAttribute), inherit: false))
                AddMethod(method.IsStatic ? "continuation" : "operation", method, method.IsStatic ? null : type);
        }

        rows.UnionWith(unresolved.Select(site => "unresolved: " + site));
        return new Surface(string.Concat(rows.Select(row => row + "\n")), namingProblems, unresolved);
    }

    private static string Row(string kind, string name, string source, string method, string signature) =>
        string.Join('\t', kind, JsonSerializer.Serialize(name, Names), source, method, signature);

    internal static string Display(MethodBase method) =>
        $"{method.DeclaringType?.FullName}.{method.Name}";

    private sealed record Surface(string Text, SortedSet<string> NamingProblems, SortedSet<string> Unresolved);
}
