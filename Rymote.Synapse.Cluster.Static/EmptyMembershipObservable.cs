using Rymote.Synapse.Cluster;

namespace Rymote.Synapse.Cluster.Static;

internal sealed class EmptyMembershipObservable : IObservable<MembershipChange>
{
    public IDisposable Subscribe(IObserver<MembershipChange> observer) => new EmptyMembershipSubscription();
}
