namespace Rymote.Synapse.TypeRegistry;

using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using Rymote.Synapse.Attributes;
using Rymote.Synapse.Serialization;

public sealed class TypeRegistry : ITypeRegistry
{
    private RegistrySnapshot _snapshot = new(
        ImmutableDictionary<Type, string>.Empty,
        ImmutableDictionary<string, Type>.Empty);

    public void Register(Type runtimeType, string wireTypeName)
    {
        ArgumentNullException.ThrowIfNull(runtimeType);
        ArgumentException.ThrowIfNullOrEmpty(wireTypeName);
        StoreMapping(runtimeType, wireTypeName);
    }

    public string GetTypeName(Type runtimeType)
    {
        ArgumentNullException.ThrowIfNull(runtimeType);

        if (_snapshot.TypeToName.TryGetValue(runtimeType, out string? existing))
        {
            return existing;
        }

        string derived = DeriveTypeName(runtimeType);
        StoreMapping(runtimeType, derived);
        return derived;
    }

    public Type ResolveType(string wireTypeName)
    {
        ArgumentException.ThrowIfNullOrEmpty(wireTypeName);

        if (_snapshot.NameToType.TryGetValue(wireTypeName, out Type? type))
        {
            return type;
        }

        throw new KeyNotFoundException($"Wire type name not registered: '{wireTypeName}'.");
    }

    public bool TryResolveType(string wireTypeName, [NotNullWhen(true)] out Type? runtimeType)
    {
        if (string.IsNullOrEmpty(wireTypeName))
        {
            runtimeType = null;
            return false;
        }

        return _snapshot.NameToType.TryGetValue(wireTypeName, out runtimeType);
    }

    private static string DeriveTypeName(Type type)
    {
        SynapseMessageAttribute? attribute =
            type.GetCustomAttribute<SynapseMessageAttribute>(inherit: false);
        return attribute is not null
            ? attribute.TypeName
            : TypeNameConventions.Derive(type);
    }

    private void StoreMapping(Type runtimeType, string wireTypeName)
    {
        while (true)
        {
            RegistrySnapshot current = _snapshot;
            RegistrySnapshot next = new(
                current.TypeToName.SetItem(runtimeType, wireTypeName),
                current.NameToType.SetItem(wireTypeName, runtimeType));

            if (Interlocked.CompareExchange(ref _snapshot, next, current) == current)
            {
                return;
            }
        }
    }

    private sealed record RegistrySnapshot(
        ImmutableDictionary<Type, string> TypeToName,
        ImmutableDictionary<string, Type> NameToType);
}
