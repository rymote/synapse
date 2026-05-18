namespace Rymote.Synapse.Persistence.Memory;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Rymote.Synapse;
using Rymote.Synapse.Persistence;

public static class MemorySynapseBuilderExtensions
{
    public static ISynapseBuilder UseMemoryPersistence(
        this ISynapseBuilder builder,
        Action<MemoryPersistenceOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);

        MemoryPersistenceOptions options = new();
        configure?.Invoke(options);

        builder.Services.AddSingleton(options);
        builder.Services.Replace(ServiceDescriptor.Singleton<IMessageLog>(
            _ => new InMemoryMessageLog(options)));

        return builder;
    }
}
