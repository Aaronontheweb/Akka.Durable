using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;

namespace Akka.Durable;

internal static class ReplyCommand
{
    internal const DynamicallyAccessedMemberTypes ConversionMembers =
        DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.PublicMethods;

    internal static void Validate(IEnumerable<IReadOnlyList<string>> protocols)
    {
        var problems = protocols.SelectMany(protocol => protocol).Order(StringComparer.Ordinal).ToArray();
        if (problems.Length != 0)
            throw new InvalidOperationException("Durable entity reply command conversion failed." + Environment.NewLine +
                string.Join(Environment.NewLine, problems));
    }
}

internal static class ReplyCommand<[DynamicallyAccessedMembers(ReplyCommand.ConversionMembers)] TCommand>
{
    private const string CommandProtocol = "command protocol";
    private sealed record Conversion(Func<object, TCommand>? Apply, int Matches = 0);

    private static readonly ConcurrentDictionary<Type, Lazy<Conversion>> Conversions = new();
    private static readonly Lazy<string[]> Problems = new(Scan);

    internal static TCommand Convert<TReply>(IReplies<TCommand, TReply> command) where TReply : notnull
    {
        ArgumentNullException.ThrowIfNull(command);
        return ConvertCase(command);
    }

    internal static TCommand ConvertCase(object value) => ConvertCase(value, CommandProtocol);

    internal static TCommand ConvertCase(object value, string typeDescription)
    {
        var conversion = ForCase(value.GetType());
        return conversion.Apply is { } apply ? apply(value) :
            throw new InvalidOperationException(DescribeError(value.GetType(), typeDescription, conversion.Matches));
    }

    internal static bool CanConvert(Type type) => ForCase(type).Apply is not null;

    internal static IReadOnlyList<string> FindProblems() => Problems.Value;

    private static Conversion ForCase(Type type) =>
        Conversions.GetOrAdd(type, static type => new Lazy<Conversion>(() => Resolve(type))).Value;

    // slopwatch-ignore: SW002 Startup validates the cases available in the published command assembly.
    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Validation enumerates the command assembly's available types.")]
    private static string[] Scan() =>
        typeof(TCommand).Assembly.GetTypes()
            .Where(IsReplyCase)
            .Select(type => (Type: type, Conversion: ForCase(type)))
            .Where(problem => problem.Conversion.Apply is null)
            .Select(problem => DescribeError(problem.Type, CommandProtocol, problem.Conversion.Matches))
            .ToArray();

    // slopwatch-ignore: SW002 Startup checks retained marker interfaces. Conversion members are rooted independently.
    [UnconditionalSuppressMessage("Trimming", "IL2070", Justification = "Validation checks available interface metadata. Conversion uses rooted command members.")]
    private static bool IsReplyCase(Type type) =>
        !type.IsInterface && type.GetInterfaces().Any(contract =>
            contract.IsGenericType && contract.GetGenericTypeDefinition() == typeof(IReplies<,>) &&
            contract.GenericTypeArguments[0] == typeof(TCommand));

    private static Conversion Resolve(Type caseType)
    {
        var protocol = typeof(TCommand);
        if (protocol.IsAssignableFrom(caseType))
            return new(value => (TCommand)value);

        var constructors = protocol.IsAbstract
            ? []
            : protocol.GetConstructors().Where(constructor => TakesCase(constructor, caseType)).ToArray();
        var factories = protocol.GetMethods(BindingFlags.Public | BindingFlags.Static | BindingFlags.FlattenHierarchy)
            .Where(method => !method.IsAbstract && !method.IsGenericMethod &&
                method.ReturnType == protocol && TakesCase(method, caseType))
            .ToArray();

        if (constructors.Length == 1 && factories.Length == 0)
            return new(value => (TCommand)constructors[0].Invoke(BindingFlags.DoNotWrapExceptions, null, [value], null));
        if (constructors.Length == 0 && factories.Length == 1)
            return new(value => (TCommand)factories[0].Invoke(null, BindingFlags.DoNotWrapExceptions, null, [value], null)!);

        return new(null, constructors.Length + factories.Length);
    }

    private static string DescribeError(Type type, string typeDescription, int matches)
    {
        var reason = matches switch
        {
            > 1 => "More than one conversion matches. Keep one public constructor or public static factory taking exactly that case type.",
            _ when typeDescription == CommandProtocol =>
                "Make the case a command or add a public constructor or public static factory taking exactly that case type.",
            _ => "Add a public constructor or public static factory taking exactly that case type.",
        };
        return $"Case [{type}] cannot convert to {typeDescription} [{typeof(TCommand)}]. {reason}";
    }

    private static bool TakesCase(MethodBase member, Type caseType) =>
        member.GetParameters() is [{ ParameterType: var parameter }] && parameter == caseType;
}
