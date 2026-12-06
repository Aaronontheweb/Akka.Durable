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

internal static class WorkValues
{
    private static readonly HashSet<Type> ScalarTypes =
    [
        typeof(bool), typeof(byte), typeof(sbyte), typeof(short), typeof(ushort), typeof(int), typeof(uint),
        typeof(long), typeof(ulong), typeof(float), typeof(double), typeof(decimal), typeof(char), typeof(string),
        typeof(Guid), typeof(DateTime), typeof(DateTimeOffset), typeof(TimeSpan),
    ];

    public static bool IsScalar(Type type) => ScalarTypes.Contains(type);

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
        _ => value,
    };

    public static object? Decode(object? value) => value is IWorkScalar scalar ? scalar.Value : value;
}
