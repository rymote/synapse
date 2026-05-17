namespace Rymote.Synapse;

using System.Collections.Concurrent;

public sealed class SynapseBusOptions
{
    private readonly ConcurrentDictionary<Type, MessageTypeOptions> _typeOptions = new();

    public NodeIdentity NodeIdentity { get; set; } = NodeIdentity.NewIdentity();

    public MessageTypeOptions GetOrAdd(Type payloadType) =>
        _typeOptions.GetOrAdd(payloadType, _ => new MessageTypeOptions());

    public MessageTypeOptions<TPayload> GetOrAddTyped<TPayload>()
    {
        return (MessageTypeOptions<TPayload>)_typeOptions.GetOrAdd(
            typeof(TPayload),
            _ => new MessageTypeOptions<TPayload>());
    }

    public bool TryGet(Type payloadType, out MessageTypeOptions options) =>
        _typeOptions.TryGetValue(payloadType, out options!);
}
