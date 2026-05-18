using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;
using Rymote.Synapse.Persistence;

namespace Rymote.Synapse.Persistence.File;

public static class FileSynapseBuilderExtensions
{
    public static ISynapseBuilder UseFilePersistence(
        this ISynapseBuilder builder,
        Action<FileMessageLogOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        FileMessageLogOptions options = new() { DataDirectory = "" };
        configure(options);
        if (string.IsNullOrEmpty(options.DataDirectory))
        {
            throw new InvalidOperationException(
                $"{nameof(FileMessageLogOptions.DataDirectory)} must be set.");
        }

        builder.Services.AddSingleton(options);

        builder.Services.Replace(ServiceDescriptor.Singleton<IMessageLog>(serviceProvider =>
        {
            ILoggerFactory loggerFactory = serviceProvider.GetRequiredService<ILoggerFactory>();
            return FileMessageLog.OpenAsync(options, loggerFactory).GetAwaiter().GetResult();
        }));
        builder.Services.AddSingleton<ITrackedMessageLog>(serviceProvider =>
            (ITrackedMessageLog)serviceProvider.GetRequiredService<IMessageLog>());

        return builder;
    }
}
