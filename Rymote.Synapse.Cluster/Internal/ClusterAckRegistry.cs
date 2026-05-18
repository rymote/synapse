using System.Collections.Concurrent;
using Rymote.Synapse.Cluster.Wire;

namespace Rymote.Synapse.Cluster.Internal;

internal sealed class ClusterAckRegistry
{
    private readonly ConcurrentDictionary<Guid, Action<ClusterAck>> _handlers = new();

    public void Register(Guid messageId, Action<ClusterAck> handler)
    {
        _handlers[messageId] = handler;
    }

    public void Unregister(Guid messageId)
    {
        _handlers.TryRemove(messageId, out _);
    }

    public bool TryDispatch(Guid messageId, ClusterAck ack)
    {
        if (_handlers.TryRemove(messageId, out Action<ClusterAck>? handler))
        {
            handler(ack);
            return true;
        }
        return false;
    }
}
