namespace Rymote.Synapse.Attributes;

[AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct, Inherited = false)]
public sealed class SynapseMessageAttribute(string typeName) : Attribute
{
    public string TypeName { get; } = typeName;
}
