using System.Reflection;
using System.Reflection.Metadata;
using System.Reflection.Metadata.Ecma335;
using System.Runtime.InteropServices;

namespace Akka.Durable.TestKit;

internal static class DurableSurfaceMethods
{
    private const BindingFlags SurfaceMethods = BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly;

    internal static IEnumerable<MethodInfo> PinnedMethods(Assembly assembly, Action<string, Exception> skipped)
    {
        // These fixtures can never contribute an application operation, even if passed explicitly.
        if (assembly.GetName().Name == "Akka.Durable.TestKit.Xunit") yield break;

        // Look for pins in metadata before loading any type. An unrelated type can have an
        // unavailable base class (for example an optional hosted test fixture).
        using var image = ReadMetadata(assembly);
        if (image is not null)
        {
            var metadata = image.GetMetadataReader();
            foreach (var handle in metadata.MethodDefinitions)
            {
                var candidate = metadata.GetMethodDefinition(handle);
                const MethodAttributes mask = MethodAttributes.MemberAccessMask | MethodAttributes.Static;
                if ((candidate.Attributes & mask) != MethodAttributes.Public ||
                    !candidate.GetCustomAttributes().Any(handle => HasDurableAttribute(metadata, handle)))
                    continue;

                MethodInfo? method = null;
                try
                {
                    if (assembly.ManifestModule.ResolveMethod(MetadataTokens.GetToken(handle)) is MethodInfo found &&
                        found.IsDefined(typeof(DurableAttribute), inherit: false))
                    {
                        // Resolve the signature while we still know which candidate failed.
                        found.GetParameters();
                        _ = found.ReturnType;
                        method = found;
                    }
                }
                catch (Exception failure) when (IsLoadFailure(failure))
                {
                    var declaring = metadata.GetTypeDefinition(candidate.GetDeclaringType());
                    skipped($"'{metadata.GetString(declaring.Name)}.{metadata.GetString(candidate.Name)}' in '{assembly.GetName().Name}'", failure);
                }
                if (method is not null) yield return method;
            }
            yield break;
        }

        // Reflection.Emit assemblies have no metadata image.
        Type?[] types;
        try
        {
            types = assembly.GetTypes();
        }
        catch (ReflectionTypeLoadException failure)
        {
            types = failure.Types;
            foreach (var error in failure.LoaderExceptions.OfType<Exception>())
                skipped($"types in '{assembly.GetName().Name}'", error);
        }
        foreach (var type in types.OfType<Type>())
        foreach (var method in PinnedMethods(type, skipped))
            yield return method;
    }

    private static MetadataReaderProvider? ReadMetadata(Assembly assembly)
    {
        byte[] metadata;
        unsafe
        {
            if (!assembly.TryGetRawMetadata(out var blob, out var length))
                return null;

            // SAFETY: The runtime owns these read-only bytes while the assembly is alive.
            // Copy exactly the reported span before allowing a collectible assembly to unload.
            metadata = new ReadOnlySpan<byte>(blob, length).ToArray();
            GC.KeepAlive(assembly);
        }
        return MetadataReaderProvider.FromMetadataImage(ImmutableCollectionsMarshal.AsImmutableArray(metadata));
    }

    internal static IEnumerable<MethodInfo> PinnedMethods(Type type, Action<string, Exception> skipped)
    {
        MethodInfo[] methods;
        try
        {
            methods = type.GetMethods(SurfaceMethods);
        }
        catch (Exception failure) when (IsLoadFailure(failure))
        {
            skipped($"'{type.FullName}'", failure);
            yield break;
        }
        foreach (var method in methods)
        {
            var pinned = false;
            try
            {
                pinned = method.IsDefined(typeof(DurableAttribute), inherit: false);
                if (pinned)
                {
                    method.GetParameters();
                    _ = method.ReturnType;
                }
            }
            catch (Exception failure) when (IsLoadFailure(failure))
            {
                skipped($"'{DurableSurface.Display(method)}'", failure);
                pinned = false;
            }
            if (pinned) yield return method;
        }
    }

    private static bool HasDurableAttribute(MetadataReader metadata, CustomAttributeHandle handle)
    {
        var constructor = metadata.GetCustomAttribute(handle).Constructor;
        if (constructor.Kind != HandleKind.MemberReference) return false;
        var owner = metadata.GetMemberReference((MemberReferenceHandle)constructor).Parent;
        if (owner.Kind != HandleKind.TypeReference) return false;
        var type = metadata.GetTypeReference((TypeReferenceHandle)owner);
        return metadata.StringComparer.Equals(type.Name, nameof(DurableAttribute)) &&
            metadata.StringComparer.Equals(type.Namespace, typeof(DurableAttribute).Namespace!);
    }

    private static bool IsLoadFailure(Exception failure) =>
        failure is ReflectionTypeLoadException or TypeLoadException or FileNotFoundException or FileLoadException;
}
