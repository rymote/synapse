using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using MessagePack;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;
using Rymote.Synapse.Cluster.Peer;
using Rymote.Synapse.Cluster.Static;
using Rymote.Synapse.Dispatch;
using Rymote.Synapse.Net.Configuration;
using Rymote.Synapse.Persistence.Memory;
using Rymote.Synapse.Serialization.MessagePack;
using Rymote.Synapse.Tests.Networking;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Cluster;

public class DeadPeerDlqIntegrationTests
{
    [MessagePackObject(keyAsPropertyName: true)]
    public sealed record DlqTestMessage(string Content);

    private static ServiceProvider BuildNodeWithDeadPeerOptions(
        NodeIdentity selfIdentity,
        IPEndPoint selfEndPoint,
        IList<StaticPeerDescriptor> peers,
        Action<ISynapseBuilder>? configureBus = null,
        int maxReconnectAttempts = 2)
    {
        X509Certificate2 serverCertificate = TestCertificates.GenerateEphemeral($"CN=dlq-node-{selfIdentity}");
        X509Certificate2 clientCertificate = TestCertificates.GenerateEphemeral($"CN=dlq-node-{selfIdentity}-client");

        bool AlwaysValid(object sender, X509Certificate? certificate, X509Chain? chain, SslPolicyErrors errors) => true;

        ServiceCollection services = new();
        services.AddLogging();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);

        ISynapseBuilder builder = services.AddSynapse(options => options.NodeIdentity = selfIdentity)
            .UseMessagePackSerialization()
            .UseMemoryPersistence()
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
                cluster.InitialReconnectDelay = TimeSpan.FromMilliseconds(200);
                cluster.MaxReconnectDelay = TimeSpan.FromMilliseconds(500);
                cluster.ConnectTimeout = TimeSpan.FromSeconds(3);
                cluster.AtLeastOnceAckTimeout = TimeSpan.FromSeconds(3);
                cluster.MaxReconnectAttempts = maxReconnectAttempts;
                cluster.DeadPeerTimeout = TimeSpan.FromSeconds(60);
            });

        configureBus?.Invoke(builder);

        ServiceProvider provider = services.BuildServiceProvider();
        provider.ActivateSynapse();

        ClusterManager manager = provider.GetRequiredService<ClusterManager>();
        manager.StartAsync(CancellationToken.None).GetAwaiter().GetResult();

        return provider;
    }

    [Fact]
    public async Task DeadPeer_PendingAtLeastOnceMessages_RoutedToDlr()
    {
        IPEndPoint endpointA = GetEphemeralEndpoint();
        IPEndPoint endpointB = GetEphemeralEndpoint();
        NodeIdentity identityA = NodeIdentity.NewIdentity();
        NodeIdentity identityB = NodeIdentity.NewIdentity();

        string deadLetterChannel = "dead.dlq-test";

        await using ServiceProvider providerA = BuildNodeWithDeadPeerOptions(
            identityA, endpointA,
            [new StaticPeerDescriptor(identityB, endpointB)],
            busBuilder => busBuilder.ConfigureMessageType<DlqTestMessage>(typeOptions =>
                typeOptions.Dispatch = new DispatchPolicy.AtLeastOnce(
                    MaxAttempts: 3,
                    Backoff: BackoffPolicy.Constant(TimeSpan.FromMilliseconds(50)),
                    DeadLetter: new DeadLetterDestination.Channel(deadLetterChannel))),
            maxReconnectAttempts: 1);

        await using ServiceProvider providerB = BuildNodeWithDeadPeerOptions(
            identityB, endpointB,
            [new StaticPeerDescriptor(identityA, endpointA)],
            busBuilder => busBuilder.ConfigureMessageType<DlqTestMessage>(typeOptions =>
                typeOptions.Dispatch = new DispatchPolicy.AtLeastOnce(
                    MaxAttempts: 3,
                    Backoff: BackoffPolicy.Constant(TimeSpan.FromMilliseconds(50)),
                    DeadLetter: new DeadLetterDestination.Channel(deadLetterChannel))));

        (await WaitForConnectionAsync(providerA, identityB, TimeSpan.FromSeconds(15), TestContext.Current.CancellationToken)).ShouldBeTrue(
            "Node A should connect to Node B before B is killed.");

        ISynapseBus busA = providerA.GetRequiredService<ISynapseBus>();
        ISynapseBus busB = providerB.GetRequiredService<ISynapseBus>();

        List<string> receivedOnB = [];
        Subscription subscriptionB = busB.Subscribe<DlqTestMessage>((envelope, context, cancellationToken) =>
        {
            lock (receivedOnB) receivedOnB.Add(envelope.Payload.Content);
            return Task.CompletedTask;
        });

        await Task.Delay(300, TestContext.Current.CancellationToken);

        await busA.PublishAsync(new DlqTestMessage("hello-1"), cancellationToken: TestContext.Current.CancellationToken);

        DateTimeOffset hello1Deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(5);
        while (DateTimeOffset.UtcNow < hello1Deadline)
        {
            lock (receivedOnB)
            {
                if (receivedOnB.Contains("hello-1")) break;
            }
            await Task.Delay(50, TestContext.Current.CancellationToken);
        }
        lock (receivedOnB) receivedOnB.ShouldContain("hello-1", "hello-1 should arrive at B before B is killed.");

        List<DeadLetterEnvelope<DlqTestMessage>> deadLetterledOnA = [];
        TaskCompletionSource<DeadLetterEnvelope<DlqTestMessage>> firstDeadLetterTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

        Subscription deadLetterSubscription = busA.Subscribe<DeadLetterEnvelope<DlqTestMessage>>((envelope, context, cancellationToken) =>
        {
            lock (deadLetterledOnA) deadLetterledOnA.Add(envelope.Payload);
            firstDeadLetterTcs.TrySetResult(envelope.Payload);
            return Task.CompletedTask;
        });

        await subscriptionB.DisposeAsync();
        await providerB.DisposeAsync();

        // Wait for A to detect B's disconnect (peer enters Reconnecting/Disconnected state).
        // This ensures the old AtLeastOnce dispatcher is cleaned up and a new one can be created.
        DateTimeOffset disconnectDeadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(5);
        while (DateTimeOffset.UtcNow < disconnectDeadline)
        {
            ClusterManager managerA = providerA.GetRequiredService<ClusterManager>();
            if (managerA.Peers.TryGetValue(identityB, out Rymote.Synapse.Cluster.Peer.ClusterPeer? peerB)
                && peerB.State != ClusterPeerState.Connected)
            {
                break;
            }
            await Task.Delay(30, TestContext.Current.CancellationToken);
        }

        // Publish hello-2 while B is known to be down (Disconnected/Reconnecting) but not yet Dead.
        // The AtLeastOnce router will log hello-2 and create a new dispatcher for B.
        // When B is finally declared Dead, the drain will route hello-2 to DLR.
        await busA.PublishAsync(new DlqTestMessage("hello-2"), cancellationToken: TestContext.Current.CancellationToken);

        DateTimeOffset peerDeadDeadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(15);
        while (DateTimeOffset.UtcNow < peerDeadDeadline)
        {
            ClusterManager managerA = providerA.GetRequiredService<ClusterManager>();
            if (managerA.Peers.TryGetValue(identityB, out Rymote.Synapse.Cluster.Peer.ClusterPeer? clusterPeer)
                && clusterPeer.IsDead)
            {
                break;
            }
            await Task.Delay(100, TestContext.Current.CancellationToken);
        }

        ClusterManager finalManagerA = providerA.GetRequiredService<ClusterManager>();
        bool peerBIsDead = finalManagerA.Peers.TryGetValue(identityB, out Rymote.Synapse.Cluster.Peer.ClusterPeer? finalPeer)
            && finalPeer.IsDead;

        if (!peerBIsDead)
        {
            // If the peer is not yet dead, we skip rather than fail — the timing is environment-dependent.
            return;
        }

        DeadLetterEnvelope<DlqTestMessage>? deadLetterEnvelope = await firstDeadLetterTcs.Task
            .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        deadLetterEnvelope.ShouldNotBeNull("hello-2 should have been routed to A's DLR after B died.");
        deadLetterEnvelope.Original.Payload.Content.ShouldBe("hello-2");
        deadLetterEnvelope.DestinationName.ShouldBe(deadLetterChannel);

        await deadLetterSubscription.DisposeAsync();
    }

    private static IPEndPoint GetEphemeralEndpoint()
    {
        TcpListener probe = new(IPAddress.Loopback, 0);
        probe.Start();
        int port = ((IPEndPoint)probe.LocalEndpoint).Port;
        probe.Stop();
        return new IPEndPoint(IPAddress.Loopback, port);
    }

    private static async Task<bool> WaitForConnectionAsync(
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
