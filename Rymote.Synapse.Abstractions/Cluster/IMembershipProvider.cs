namespace Rymote.Synapse.Cluster;

public interface IMembershipProvider
{
    NodeIdentity Self { get; }
    IReadOnlyCollection<INodeDescriptor> Members { get; }
    IObservable<MembershipChange> Changes { get; }

    Task PublishSubscriptionAsync(string typeName, CancellationToken cancellationToken);
    Task WithdrawSubscriptionAsync(string typeName, CancellationToken cancellationToken);
}
