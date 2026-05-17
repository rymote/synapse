namespace Rymote.Synapse;

public readonly record struct SubscriptionId(Guid Value)
{
    public static SubscriptionId NewIdentity() => new(Guid.CreateVersion7());

    public override string ToString() => Value.ToString("N");
}
