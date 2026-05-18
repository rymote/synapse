namespace Rymote.Synapse.Cluster;

using System.Net;

public interface IMembershipProvider
{
    NodeIdentity Self { get; }
    IReadOnlyCollection<INodeDescriptor> Members { get; }
    IObservable<MembershipChange> Changes { get; }
    EndPoint? SelfEndPoint { get; }

    Task PublishSubscriptionAsync(string typeName, CancellationToken cancellationToken);
    Task WithdrawSubscriptionAsync(string typeName, CancellationToken cancellationToken);
}
