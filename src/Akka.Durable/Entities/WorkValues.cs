using System.Diagnostics.CodeAnalysis;
using Akka.Serialization.V2;

namespace Akka.Durable;

// Give scalar values a typed field inside the framework serializer. Custom values still
// use an Akka envelope and keep their application's serializer and manifest.
[AkkaSerializable]
internal sealed record WorkScalar<T>([property: AkkaField(0)] T Value) : IWorkScalar
{
    object? IWorkScalar.Value => Value;
}

internal interface IWorkScalar
{
    object? Value { get; }
}

[AkkaSerializable(Manifest = "durable-work-scalar-enum-v1")]
internal sealed record WorkEnum(
    [property: AkkaField(0)] string TypeName,
    [property: AkkaField(1)] string AssemblyName,
    [property: AkkaField(2)] ulong Bits) : IWorkScalar, IDurableEntityProtocol
{
    internal static WorkEnum Encode(Enum value)
    {
        var type = value.GetType();
        var stored = new WorkEnum(type.FullName!, type.Assembly.GetName().Name!, ToBits(value));
        stored.Validate(type, value);
        return stored;
    }

    object IWorkScalar.Value => Decode();

    // slopwatch-ignore-start: SW002 Recovery fails with the stored enum name if its metadata is missing.
    [UnconditionalSuppressMessage("Trimming", "IL2026",
        Justification = "Durable enum values must retain their type metadata. Missing types fail recovery with the stored name.")]
    [UnconditionalSuppressMessage("Trimming", "IL2057",
        Justification = "The enum name comes from the journal. Recovery checks whether the application still contains that type.")]
    // slopwatch-ignore-end
    private object Decode()
    {
        var type = AppDomain.CurrentDomain.GetAssemblies()
            .FirstOrDefault(assembly => assembly.GetName().Name == AssemblyName)?.GetType(TypeName)
            ?? Type.GetType($"{TypeName}, {AssemblyName}");
        if (type is not { IsEnum: true })
            throw new InvalidOperationException($"Stored enum '{TypeName}, {AssemblyName}' cannot be found. Restore the enum type and its metadata.");

        var value = (Enum)Enum.ToObject(type, Bits);
        Validate(type, value);
        return value;
    }

    private void Validate(Type type, Enum value)
    {
        if (ToBits(value) == Bits && (Enum.IsDefined(type, value) || IsCombination(type))) return;
        throw new InvalidOperationException($"Stored enum '{TypeName}, {AssemblyName}' has no value for the underlying bits 0x{Bits:X}.");
    }

    private bool IsCombination(Type type)
    {
        if (!type.IsDefined(typeof(FlagsAttribute), inherit: false)) return false;
        ulong definedBits = 0;
        foreach (var flag in Enum.GetValuesAsUnderlyingType(type))
        {
            var flagBits = ToBits((IConvertible)flag);
            if ((Bits & flagBits) == flagBits) definedBits |= flagBits;
        }
        return Bits == definedBits;
    }

    private static ulong ToBits(IConvertible value) => value.GetTypeCode() switch
    {
        TypeCode.SByte or TypeCode.Int16 or TypeCode.Int32 or TypeCode.Int64 => unchecked((ulong)value.ToInt64(null)),
        _ => value.ToUInt64(null),
    };
}

internal static class WorkValues
{
    private static readonly HashSet<Type> ScalarTypes =
    [
        typeof(bool), typeof(byte), typeof(sbyte), typeof(short), typeof(ushort), typeof(int), typeof(uint),
        typeof(long), typeof(ulong), typeof(float), typeof(double), typeof(decimal), typeof(char), typeof(string),
        typeof(Guid), typeof(DateTime), typeof(DateTimeOffset), typeof(TimeSpan),
    ];

    public static bool IsScalar(Type type) => type.IsEnum || ScalarTypes.Contains(type);

    public static object? Encode(object? value) => value switch
    {
        bool scalar => new WorkScalar<bool>(scalar),
        byte scalar => new WorkScalar<byte>(scalar),
        sbyte scalar => new WorkScalar<sbyte>(scalar),
        short scalar => new WorkScalar<short>(scalar),
        ushort scalar => new WorkScalar<ushort>(scalar),
        int scalar => new WorkScalar<int>(scalar),
        uint scalar => new WorkScalar<uint>(scalar),
        long scalar => new WorkScalar<long>(scalar),
        ulong scalar => new WorkScalar<ulong>(scalar),
        float scalar => new WorkScalar<float>(scalar),
        double scalar => new WorkScalar<double>(scalar),
        decimal scalar => new WorkScalar<decimal>(scalar),
        char scalar => new WorkScalar<char>(scalar),
        string scalar => new WorkScalar<string>(scalar),
        Guid scalar => new WorkScalar<Guid>(scalar),
        DateTime scalar => new WorkScalar<DateTime>(scalar),
        DateTimeOffset scalar => new WorkScalar<DateTimeOffset>(scalar),
        TimeSpan scalar => new WorkScalar<TimeSpan>(scalar),
        Enum scalar => WorkEnum.Encode(scalar),
        _ => value,
    };

    public static object? Decode(object? value) => value is IWorkScalar scalar ? scalar.Value : value;
}
