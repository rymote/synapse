using Rymote.Synapse.Cluster;

namespace Rymote.Synapse.Cluster.Kubernetes.Internal;

internal sealed class MembershipChangeSubject : IObservable<MembershipChange>
{
    private readonly object _observersLock = new();
    private readonly List<IObserver<MembershipChange>> _observers = [];

    public IDisposable Subscribe(IObserver<MembershipChange> observer)
    {
        ArgumentNullException.ThrowIfNull(observer);

        lock (_observersLock)
        {
            _observers.Add(observer);
        }

        return new ObserverSubscription(this, observer);
    }

    public void Publish(MembershipChange change)
    {
        IObserver<MembershipChange>[] snapshot;
        lock (_observersLock)
        {
            snapshot = [.. _observers];
        }

        foreach (IObserver<MembershipChange> observer in snapshot)
        {
            observer.OnNext(change);
        }
    }

    private void Unsubscribe(IObserver<MembershipChange> observer)
    {
        lock (_observersLock)
        {
            _observers.Remove(observer);
        }
    }

    private sealed class ObserverSubscription : IDisposable
    {
        private readonly MembershipChangeSubject _subject;
        private readonly IObserver<MembershipChange> _observer;
        private bool _isDisposed;

        public ObserverSubscription(MembershipChangeSubject subject, IObserver<MembershipChange> observer)
        {
            _subject = subject;
            _observer = observer;
        }

        public void Dispose()
        {
            if (_isDisposed)
            {
                return;
            }

            _isDisposed = true;
            _subject.Unsubscribe(_observer);
        }
    }
}
