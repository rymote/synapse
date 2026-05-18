namespace Rymote.Synapse.Net.Configuration;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;
using Rymote.Synapse.Net.Quic;
using Rymote.Synapse.Net.Tcp;
using Rymote.Synapse.Networking;

public static class NetSynapseBuilderExtensions
{
    public static ISynapseBuilder UseTcpTransport(
        this ISynapseBuilder builder,
        Action<TcpTransportOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        EnsureNoOtherTransport(builder);

        TcpTransportOptions options = CreateUninitializedTcpOptions();
        configure(options);

        builder.Services.AddSingleton(options);
        builder.Services.Replace(ServiceDescriptor.Singleton<ITransport>(serviceProvider =>
            new TcpTransport(
                options,
                serviceProvider.GetRequiredService<SynapseBusOptions>().NodeIdentity,
                serviceProvider.GetRequiredService<ILoggerFactory>())));

        return builder;
    }

    public static ISynapseBuilder UseQuicTransport(
        this ISynapseBuilder builder,
        Action<QuicTransportOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        EnsureNoOtherTransport(builder);

        QuicTransportOptions options = CreateUninitializedQuicOptions();
        configure(options);

        builder.Services.AddSingleton(options);
        builder.Services.Replace(ServiceDescriptor.Singleton<ITransport>(serviceProvider =>
            new QuicTransport(
                options,
                serviceProvider.GetRequiredService<SynapseBusOptions>().NodeIdentity,
                serviceProvider.GetRequiredService<ILoggerFactory>())));

        return builder;
    }

    private static void EnsureNoOtherTransport(ISynapseBuilder builder)
    {
        bool alreadyRegistered = builder.Services.Any(descriptor => descriptor.ServiceType == typeof(ITransport));
        if (alreadyRegistered)
        {
            throw new InvalidOperationException(
                "An ITransport is already registered. Call exactly one of UseTcpTransport or UseQuicTransport.");
        }
    }

    // RuntimeHelpers.GetUninitializedObject bypasses the `required` compile-time constraint on
    // TcpTransportOptions.ServerCertificate / ClientCertificate. Because GetUninitializedObject
    // skips constructors and property initializers, we must manually restore the base-class
    // defaults here so MaxFrameSize, HandshakeTimeout, etc. have sensible values before the
    // caller's configure delegate runs.
#pragma warning disable IL2091
    private static TcpTransportOptions CreateUninitializedTcpOptions()
    {
        TcpTransportOptions options = (TcpTransportOptions)System.Runtime.CompilerServices.RuntimeHelpers
            .GetUninitializedObject(typeof(TcpTransportOptions));
        ApplyNetTransportDefaults(options);
        options.NoDelay = true;
        return options;
    }

    private static QuicTransportOptions CreateUninitializedQuicOptions()
    {
        QuicTransportOptions options = (QuicTransportOptions)System.Runtime.CompilerServices.RuntimeHelpers
            .GetUninitializedObject(typeof(QuicTransportOptions));
        ApplyNetTransportDefaults(options);
        options.ApplicationProtocols = new System.Collections.Generic.List<string> { "rymote-synapse/1" };
        options.MaxBidirectionalStreams = 256;
        return options;
    }

    private static void ApplyNetTransportDefaults(NetTransportOptions options)
    {
        options.MaxFrameSize = 64 * 1024 * 1024;
        options.KeepAliveInterval = System.TimeSpan.FromSeconds(5);
        options.MaxMissedHeartbeats = 3;
        options.HandshakeTimeout = System.TimeSpan.FromSeconds(10);
        options.MaxStreamReceiveBuffer = 64;
        typeof(NetTransportOptions)
            .GetProperty(nameof(NetTransportOptions.ProtocolVersion))!
            .SetValue(options, 1);
    }
#pragma warning restore IL2091
}
