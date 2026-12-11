using System.Reflection;
using Akka.Serialization.V2;
using Xunit;

namespace Akka.Durable.Tests;

public sealed class StoredRecordApprovalSpecs
{
    [Fact]
    public void Library_stored_record_manifests_and_fields_match_the_approval()
    {
        var serializer = typeof(DurableEntitySerializer);
        var roots = serializer.Assembly.GetTypes().Where(type => !type.IsAbstract &&
            (type.IsAssignableTo(typeof(IDurableJournalRecord)) || type.IsAssignableTo(typeof(IDurableReminderPayload))));
        var records = new HashSet<Type>();
        foreach (var type in roots.Append(typeof(WorkEnum)).Append(typeof(StoredMethod)).Append(typeof(StoredArgument)))
            Include(type);

        // The scalar envelopes can appear inside object fields. Their manifests are on the serializer.
        var scalarManifests = serializer.GetCustomAttributesData()
            .Where(attribute => attribute.AttributeType.IsGenericType &&
                attribute.AttributeType.GetGenericTypeDefinition() == typeof(AkkaSerializerIncludesAttribute<>) &&
                attribute.AttributeType.GenericTypeArguments[0].IsAssignableTo(typeof(IWorkScalar)))
            .ToDictionary(attribute => attribute.AttributeType.GenericTypeArguments[0], attribute =>
                (string?)attribute.NamedArguments.Single(argument => argument.MemberName == "Manifest").TypedValue.Value);
        foreach (var type in scalarManifests.Keys)
            Include(type);

        var actual = records.Select(Row).Order(StringComparer.Ordinal).ToArray();
        var path = Path.Combine(AppContext.BaseDirectory, "StoredRecords.approved.txt");
        var approved = File.ReadAllLines(path).Where(line => line.Length > 0 && !line.StartsWith('#')).ToArray();
        var removed = approved.Except(actual).Select(row => $"- {row}");
        var added = actual.Except(approved).Select(row => $"+ {row}");

        Assert.True(actual.SequenceEqual(approved),
            "Library stored records differ from StoredRecords.approved.txt. A changed or removed line breaks stored data " +
            "and needs a new manifest for any replacement schema. Record the reason for a deliberate break.\n" +
            string.Join('\n', removed.Concat(added)));

        void Include(Type type)
        {
            if (type.IsArray)
                Include(type.GetElementType()!);
            if (type.IsGenericType)
                foreach (var argument in type.GenericTypeArguments)
                    Include(argument);

            if (type.Assembly != serializer.Assembly || type.IsEnum || !records.Add(type)) return;
            foreach (var (property, _) in Fields(type))
                Include(property.PropertyType);
        }

        string Row(Type type)
        {
            var manifest = scalarManifests.GetValueOrDefault(type) ?? type.GetCustomAttribute<AkkaSerializableAttribute>()?.Manifest;
            Assert.True(!string.IsNullOrWhiteSpace(manifest), $"Give stored type {type} an explicit manifest.");
            var nullability = new NullabilityInfoContext();
            var fields = Fields(type).Select(field =>
                $"{field.Index} {field.Property.Name}: {TypeName(field.Property.PropertyType, nullability.Create(field.Property))}");
            return $"{manifest} | {TypeName(type)} | {string.Join(", ", fields)}".TrimEnd();
        }
    }

    private static IEnumerable<(PropertyInfo Property, int Index)> Fields(Type type) =>
        type.GetProperties(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance)
            .Select(property => (Property: property, Field: property.GetCustomAttribute<AkkaFieldAttribute>()))
            .Where(entry => entry.Field is not null)
            .Select(entry => (entry.Property, Index: entry.Field!.Index))
            .OrderBy(entry => entry.Index);

    private static string TypeName(Type type, NullabilityInfo? info = null)
    {
        if (Nullable.GetUnderlyingType(type) is { } underlying)
            return TypeName(underlying) + "?";

        var name = type.IsArray ? $"{TypeName(type.GetElementType()!, info?.ElementType)}[{new string(',', type.GetArrayRank() - 1)}]"
            : type.IsGenericType ? type.FullName!.Split('`')[0] + "<" +
                string.Join(", ", type.GenericTypeArguments.Select((argument, index) => TypeName(argument, info?.GenericTypeArguments[index]))) + ">"
            : type.FullName!;
        return info?.ReadState == NullabilityState.Nullable ? name + "?" : name;
    }
}
