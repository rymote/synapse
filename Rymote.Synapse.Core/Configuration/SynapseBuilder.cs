namespace Rymote.Synapse;

using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Rymote.Synapse.Registration;
using Rymote.Synapse.Serialization;

internal sealed class SynapseBuilder(IServiceCollection services, SynapseBusOptions options)
    : ISynapseBuilder
{
    public IServiceCollection Services { get; } = services
        ?? throw new ArgumentNullException(nameof(services));

    public SynapseBusOptions Options { get; } = options
        ?? throw new ArgumentNullException(nameof(options));

    public ISynapseBuilder ConfigureMessageType<TPayload>(
        Action<MessageTypeOptions<TPayload>> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        MessageTypeOptions<TPayload> typeOptions = Options.GetOrAddTyped<TPayload>();
        configure(typeOptions);
        return this;
    }

    public ISynapseBuilder AddHandler<THandler>() where THandler : class
    {
        Services.AddScoped<THandler>();
        HandlerClassRegistration.Register(this, typeof(THandler));
        return this;
    }

    public ISynapseBuilder AddHandler<TPayload, THandler>()
        where THandler : class, IEventHandler<TPayload>
    {
        Services.AddScoped<THandler>();
        HandlerClassRegistration.Register(this, typeof(THandler));
        return this;
    }

    public ISynapseBuilder AddHandlersFromAssembly(Assembly assembly)
    {
        ArgumentNullException.ThrowIfNull(assembly);
        AttributeHandlerScanner.RegisterFromAssembly(this, assembly);
        return this;
    }

    public ISynapseBuilder UseSerializer<TSerializer>() where TSerializer : class, ISerializer
    {
        Services.AddSingleton<ISerializer, TSerializer>();
        return this;
    }

    public ISynapseBuilder UseTypeRegistry<TRegistry>() where TRegistry : class, ITypeRegistry
    {
        Services.AddSingleton<ITypeRegistry, TRegistry>();
        return this;
    }
}
