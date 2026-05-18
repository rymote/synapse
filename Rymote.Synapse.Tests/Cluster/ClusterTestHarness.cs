using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Rymote.Synapse.Cluster;
using Rymote.Synapse.Cluster.Peer;
using Rymote.Synapse.Cluster.Static;
using Rymote.Synapse.Net.Configuration;
using Rymote.Synapse.Persistence.File;
using Rymote.Synapse.Persistence.Memory;
using Rymote.Synapse.Serialization.MessagePack;
using Rymote.Synapse.Tests.Networking;

namespace Rymote.Synapse.Tests.Cluster;

internal static class ClusterTestHarness
{
    public static IPEndPoint GetEphemeralEndpoint()
    {
        TcpListener probe = new(IPAddress.Loopback, 0);
        probe.Start();
        int port = ((IPEndPoint)probe.LocalEndpoint).Port;
        probe.Stop();
        return new IPEndPoint(IPAddress.Loopback, port);
    }

    public static ServiceProvider BuildNode(
        NodeIdentity selfIdentity,
        IPEndPoint selfEndPoint,
        IList<StaticPeerDescriptor> peers,
        Action<ISynapseBuilder>? configureBus = null,
        string? fileDataDirectory = null)
    {
        X509Certificate2 serverCertificate = TestCertificates.GenerateEphemeral($"CN=node-{selfIdentity}");
        X509Certificate2 clientCertificate = TestCertificates.GenerateEphemeral($"CN=node-{selfIdentity}-client");

        bool AlwaysValid(object sender, X509Certificate? certificate, X509Chain? chain, SslPolicyErrors errors) => true;

        ServiceCollection services = new();
        services.AddLogging();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);

        ISynapseBuilder builder = services.AddSynapse(options => options.NodeIdentity = selfIdentity)
            .UseMessagePackSerialization();

        if (fileDataDirectory is not null)
        {
            builder = builder.UseFilePersistence(file =>
            {
                file.DataDirectory = fileDataDirectory;
                file.WriteCoalescingInterval = TimeSpan.FromMilliseconds(5);
                file.CursorFlushInterval = TimeSpan.FromMilliseconds(20);
            });
        }
        else
        {
            builder = builder.UseMemoryPersistence();
        }

        builder = builder
            .UseTcpTransport(tcp =>
            {
                tcp.ServerCertificate = serverCertificate;
                tcp.ClientCertificate = clientCertificate;
#pragma warning disable CA5359
                tcp.CertificateValidationCallback = AlwaysValid;
#pragma warning restore CA5359
                tcp.HandshakeTimeout = TimeSpan.FromSeconds(5);
            })
            .UseStaticMembership(membership =>
            {
                membership.SelfIdentity = selfIdentity;
                membership.SelfEndPoint = selfEndPoint;
                membership.Peers = peers;
            })
            .UseCluster(cluster =>
            {
                cluster.InitialReconnectDelay = TimeSpan.FromMilliseconds(50);
                cluster.MaxReconnectDelay = TimeSpan.FromMilliseconds(500);
                cluster.ConnectTimeout = TimeSpan.FromSeconds(3);
                cluster.AtLeastOnceAckTimeout = TimeSpan.FromSeconds(5);
            });

        configureBus?.Invoke(builder);

        ServiceProvider provider = services.BuildServiceProvider();
        provider.ActivateSynapse();

        ClusterManager manager = provider.GetRequiredService<ClusterManager>();
        manager.StartAsync(CancellationToken.None).GetAwaiter().GetResult();

        return provider;
    }

    public static async Task<bool> WaitForConnectionAsync(
        ServiceProvider provider,
        NodeIdentity peerIdentity,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        ClusterManager manager = provider.GetRequiredService<ClusterManager>();
        DateTimeOffset deadline = DateTimeOffset.UtcNow + timeout;
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (manager.Peers.TryGetValue(peerIdentity, out ClusterPeer? peer)
                && peer.State == ClusterPeerState.Connected)
            {
                return true;
            }
            await Task.Delay(50, cancellationToken);
        }
        return false;
    }
}
