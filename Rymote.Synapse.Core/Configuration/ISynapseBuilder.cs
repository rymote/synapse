namespace Rymote.Synapse;

using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Rymote.Synapse.Serialization;

public interface ISynapseBuilder
{
    IServiceCollection Services { get; }

    ISynapseBuilder ConfigureMessageType<TPayload>(
        Action<MessageTypeOptions<TPayload>> configure);

    ISynapseBuilder AddHandler<THandler>() where THandler : class;

    ISynapseBuilder AddHandler<TPayload, THandler>()
        where THandler : class, IEventHandler<TPayload>;

    ISynapseBuilder AddHandlersFromAssembly(Assembly assembly);

    ISynapseBuilder UseSerializer<TSerializer>() where TSerializer : class, ISerializer;

    ISynapseBuilder UseTypeRegistry<TRegistry>() where TRegistry : class, ITypeRegistry;
}
