namespace Rymote.Synapse.Serialization.MessagePack;

using global::MessagePack;
using global::MessagePack.Resolvers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

public static class MessagePackSynapseBuilderExtensions
{
    public static ISynapseBuilder UseMessagePackSerialization(
        this ISynapseBuilder builder,
        Action<MessagePackSerializerOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);

        MessagePackSerializerOptions options = MessagePackSerializerOptions.Standard
            .WithResolver(StandardResolver.Instance);
        configure?.Invoke(options);

        builder.Services.Replace(ServiceDescriptor.Singleton<ISerializer>(
            _ => new MessagePackPayloadSerializer(options)));
        builder.Services.Replace(ServiceDescriptor.Singleton<IEnvelopeCodec>(
            _ => new MessagePackEnvelopeCodec()));

        return builder;
    }
}
