namespace Rymote.Synapse;

using System.Collections.Concurrent;
using Rymote.Synapse.Dispatch;

public sealed class SynapseBusOptions
{
    private readonly ConcurrentDictionary<Type, MessageTypeOptions> _typeOptions = new();
    private readonly ConcurrentDictionary<Type, Func<MessageTypeOptions>> _openGenericDefaults = new();

    public NodeIdentity NodeIdentity { get; set; } = NodeIdentity.NewIdentity();

    public MessageTypeOptions GetOrAdd(Type payloadType)
    {
        if (_typeOptions.TryGetValue(payloadType, out MessageTypeOptions? existing))
        {
            return existing;
        }

        if (payloadType.IsGenericType
            && _openGenericDefaults.TryGetValue(payloadType.GetGenericTypeDefinition(), out Func<MessageTypeOptions>? factory))
        {
            return _typeOptions.GetOrAdd(payloadType, _ => factory());
        }

        return _typeOptions.GetOrAdd(payloadType, _ => new MessageTypeOptions());
    }

    public MessageTypeOptions<TPayload> GetOrAddTyped<TPayload>()
    {
        return (MessageTypeOptions<TPayload>)_typeOptions.GetOrAdd(
            typeof(TPayload),
            _ => new MessageTypeOptions<TPayload>());
    }

    public bool TryGet(Type payloadType, out MessageTypeOptions options) =>
        _typeOptions.TryGetValue(payloadType, out options!);

    public void RegisterOpenGenericDefault(Type genericTypeDefinition, Func<MessageTypeOptions> factory)
    {
        ArgumentNullException.ThrowIfNull(genericTypeDefinition);
        ArgumentNullException.ThrowIfNull(factory);
        if (!genericTypeDefinition.IsGenericTypeDefinition)
        {
            throw new ArgumentException(
                $"Type {genericTypeDefinition.FullName} is not a generic type definition.",
                nameof(genericTypeDefinition));
        }
        _openGenericDefaults[genericTypeDefinition] = factory;
    }
}
