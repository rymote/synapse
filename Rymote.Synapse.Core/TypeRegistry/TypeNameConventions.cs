namespace Rymote.Synapse.TypeRegistry;

public static class TypeNameConventions
{
    public static string Derive(Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        return $"{type.Name}/v1";
    }
}
