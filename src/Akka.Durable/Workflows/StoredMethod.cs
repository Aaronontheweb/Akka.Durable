using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using Akka.Serialization.V2;

namespace Akka.Durable;

/// <summary>A reference to a workflow service operation.</summary>
[AkkaSerializable(Manifest = "durable-work-method-v2")]
public sealed record StoredMethod(
    [property: AkkaField(0)] string Name,
    [property: AkkaField(1)] string? DeclaringType,
    [property: AkkaField(2)] string? Assembly,
    [property: AkkaField(3)] string Signature) : IDurableEntityProtocol
{
    /// <summary>True when the name resolves through the host's durable pin index.</summary>
    public bool IsPinned => DeclaringType is null && Assembly is null;
}

/// <summary>One argument in a stored call.</summary>
public enum StoredArgumentKind
{
    Value,
    CancellationToken,
    Delivery,
}

// slopwatch-ignore-start: SW002 The generated serializer reads and writes the same value through its encoded property.
[SuppressMessage("Akka.Serialization", "AKKASG046", Justification = "EncodedValue serializes this property.")]
// slopwatch-ignore-end
[AkkaSerializable(Manifest = "durable-work-argument-v2")]
public sealed record StoredArgument(
    [property: AkkaField(0)] int Kind,
    object? Value = null) : IDurableEntityProtocol
{
    internal StoredArgument(object? EncodedValue, int Kind) : this(Kind, WorkValues.Decode(EncodedValue)) { }

    [AkkaField(1)]
    internal object? EncodedValue => WorkValues.Encode(Value);
}

internal sealed record WorkflowCallOptions(RetryPolicy Policy, bool HasAnswer, string? Description);

/// <summary>A call to an application service, used by durable-await workflow replay.</summary>
internal sealed record StoredCall(
    StoredMethod Method,
    ImmutableArray<StoredArgument> Arguments,
    WorkflowCallOptions Options)
{
    public string Operation => Method.Name;

    /// <summary>The supplied business values in parameter order. <see cref="Arguments"/> also includes delivery placeholders.</summary>
    public ImmutableArray<object?> BusinessArguments =>
        [.. Arguments.Where(argument => argument.Kind == (int)StoredArgumentKind.Value).Select(argument => argument.Value)];
}

