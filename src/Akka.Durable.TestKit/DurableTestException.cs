using System.Collections;
using System.Runtime.CompilerServices;

namespace Akka.Durable.TestKit;

/// <summary>A failed Akka.Durable test assertion or surface verification.</summary>
public sealed class DurableTestException(string message) : InvalidOperationException(message);

internal static class TestAssertions
{
    private static readonly EqualityComparer<object?> Values = EqualityComparer<object?>.Create(Same);

    internal static void Sequence<T>(IEnumerable<T> expected, IEnumerable<T> actual)
    {
        var expectedValues = expected.ToArray();
        var actualValues = actual.ToArray();
        if (!Same(expectedValues, actualValues))
            throw new DurableTestException($"Expected {Display(expectedValues)}. Actual: {Display(actualValues)}.");
    }

    internal static void Contains<T>(T expected, IEnumerable<T> actual)
    {
        var values = actual.ToArray();
        if (!values.Any(value => Same(expected, value)))
            throw new DurableTestException($"Expected to find {Display(expected)}. Actual: {Display(values)}.");
    }

    private static bool Same(object? expected, object? actual)
    {
        if (Equals(expected, actual)) return true;
        return (expected, actual) switch
        {
            (ITuple a, ITuple b) => TupleItems(a).SequenceEqual(TupleItems(b), Values),
            (IEnumerable a and not string, IEnumerable b and not string) =>
                a.Cast<object?>().SequenceEqual(b.Cast<object?>(), Values),
            _ => false,
        };
    }

    private static IEnumerable<object?> TupleItems(ITuple tuple) =>
        Enumerable.Range(0, tuple.Length).Select(index => tuple[index]);

    internal static string Display(object? value) => value switch
    {
        null => "null",
        IUnion union => Display(union.Value),
        string s => System.Text.Json.JsonSerializer.Serialize(s),
        ITuple tuple => $"({string.Join(", ", TupleItems(tuple).Select(Display))})",
        IEnumerable values => $"[{string.Join(", ", values.Cast<object?>().Select(Display))}]",
        _ => value.ToString() ?? value.GetType().Name,
    };
}
