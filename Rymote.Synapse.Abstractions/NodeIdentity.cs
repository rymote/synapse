namespace Rymote.Synapse;

public readonly record struct NodeIdentity(Guid Value)
{
    public static NodeIdentity NewIdentity() => new(Guid.CreateVersion7());

    public override string ToString() => Value.ToString("N");
}
