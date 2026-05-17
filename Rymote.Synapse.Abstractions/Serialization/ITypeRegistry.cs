namespace Rymote.Synapse.Serialization;

using System.Diagnostics.CodeAnalysis;

public interface ITypeRegistry
{
    string GetTypeName(Type runtimeType);
    Type ResolveType(string wireTypeName);
    void Register(Type runtimeType, string wireTypeName);
    bool TryResolveType(string wireTypeName, [NotNullWhen(true)] out Type? runtimeType);
}
