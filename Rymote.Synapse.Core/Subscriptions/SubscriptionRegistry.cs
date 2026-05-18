namespace Rymote.Synapse.Subscriptions;

using System.Collections.Concurrent;
using System.Collections.Immutable;

public sealed class SubscriptionRegistry
{
    private readonly ConcurrentDictionary<Type, ImmutableArray<SubscriptionEntry>> _entriesByType = new();

    public event EventHandler<SubscriptionChangeEventArgs>? SubscriptionChanged;

    public void Register(Type payloadType, SubscriptionEntry entry)
    {
        ArgumentNullException.ThrowIfNull(payloadType);
        ArgumentNullException.ThrowIfNull(entry);

        bool wasEmpty = !_entriesByType.TryGetValue(payloadType, out ImmutableArray<SubscriptionEntry> existing)
            || existing.IsEmpty;

        _entriesByType.AddOrUpdate(
            payloadType,
            _ => ImmutableArray.Create(entry),
            (_, currentEntries) => currentEntries.Add(entry));

        if (wasEmpty)
        {
            SubscriptionChanged?.Invoke(this, new SubscriptionChangeEventArgs(payloadType, added: true));
        }
    }

    public bool Remove(Type payloadType, SubscriptionEntry entry)
    {
        ArgumentNullException.ThrowIfNull(payloadType);
        ArgumentNullException.ThrowIfNull(entry);

        while (_entriesByType.TryGetValue(payloadType, out ImmutableArray<SubscriptionEntry> current))
        {
            ImmutableArray<SubscriptionEntry> next = current.Remove(entry);
            if (current == next)
            {
                return false;
            }

            if (_entriesByType.TryUpdate(payloadType, next, current))
            {
                if (next.IsEmpty)
                {
                    SubscriptionChanged?.Invoke(this, new SubscriptionChangeEventArgs(payloadType, added: false));
                }
                return true;
            }
        }

        return false;
    }

    public ImmutableArray<SubscriptionEntry> GetEntries(Type payloadType)
    {
        ArgumentNullException.ThrowIfNull(payloadType);
        return _entriesByType.TryGetValue(payloadType, out ImmutableArray<SubscriptionEntry> existing)
            ? existing
            : ImmutableArray<SubscriptionEntry>.Empty;
    }

    public IReadOnlyCollection<SubscriptionEntry> SnapshotAll()
    {
        List<SubscriptionEntry> all = new();
        foreach (KeyValuePair<Type, ImmutableArray<SubscriptionEntry>> pair in _entriesByType)
        {
            all.AddRange(pair.Value);
        }
        return all;
    }

    public void Clear()
    {
        _entriesByType.Clear();
    }
}
