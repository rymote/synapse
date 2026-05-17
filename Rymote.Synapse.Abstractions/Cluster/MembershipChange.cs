namespace Rymote.Synapse.Cluster;

public sealed record MembershipChange(INodeDescriptor Node, MembershipChangeKind Kind);
