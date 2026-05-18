using System.Collections.Immutable;
using System.Net;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;

namespace Rymote.Synapse.Cluster.Static;

internal sealed class StaticMembershipProvider : IMembershipProvider
{
    private readonly StaticMembershipOptions _options;
    private readonly ImmutableArray<INodeDescriptor> _members;

    public StaticMembershipProvider(StaticMembershipOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (options.Peers.Any(peer => peer.Identity.Value == options.SelfIdentity.Value))
        {
            throw new ArgumentException(
                "Static peers must not include Self.", nameof(options));
        }

        _options = options;
        _members = options.Peers
            .Select(peer => (INodeDescriptor)new StaticNodeDescriptor(peer.Identity, peer.EndPoint))
            .ToImmutableArray();
    }

    public NodeIdentity Self => _options.SelfIdentity;

    public IReadOnlyCollection<INodeDescriptor> Members => _members;

    public IObservable<MembershipChange> Changes { get; } = new EmptyMembershipObservable();

    public Task PublishSubscriptionAsync(string typeName, CancellationToken cancellationToken) =>
        Task.CompletedTask;

    public Task WithdrawSubscriptionAsync(string typeName, CancellationToken cancellationToken) =>
        Task.CompletedTask;

    public EndPoint SelfEndPoint => _options.SelfEndPoint;
}
