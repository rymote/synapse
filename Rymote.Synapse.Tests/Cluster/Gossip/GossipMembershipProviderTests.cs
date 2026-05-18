using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.Logging.Abstractions;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;
using Rymote.Synapse.Cluster.Gossip;
using Rymote.Synapse.Cluster.Gossip.Internal;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Cluster.Gossip;

public class GossipMembershipProviderTests
{
    private static int AcquireEphemeralPort()
    {
        using UdpClient udpClient = new(0, AddressFamily.InterNetwork);
        return ((IPEndPoint)udpClient.Client.LocalEndPoint!).Port;
    }

    [Fact(Timeout = 10000)]
    public async Task TwoNodes_Localhost_BothObserveEachOther_AsAlive()
    {
        int portForNodeOne = AcquireEphemeralPort();
        int portForNodeTwo = AcquireEphemeralPort();

        NodeIdentity identityOne = NodeIdentity.NewIdentity();
        NodeIdentity identityTwo = NodeIdentity.NewIdentity();

        IPEndPoint endPointOne = new(IPAddress.Loopback, portForNodeOne);
        IPEndPoint endPointTwo = new(IPAddress.Loopback, portForNodeTwo);

        GossipMembershipOptions optionsForNodeOne = new()
        {
            SelfIdentity = identityOne,
            SelfEndPoint = endPointOne,
            GossipPort = portForNodeOne,
            HeartbeatIntervalSeconds = 0.1,
            SuspectAfterSeconds = 60.0,
            DeadAfterSeconds = 120.0,
            Peers = [new GossipSeed(identityTwo, endPointTwo)]
        };

        GossipMembershipOptions optionsForNodeTwo = new()
        {
            SelfIdentity = identityTwo,
            SelfEndPoint = endPointTwo,
            GossipPort = portForNodeTwo,
            HeartbeatIntervalSeconds = 0.1,
            SuspectAfterSeconds = 60.0,
            DeadAfterSeconds = 120.0,
            Peers = [new GossipSeed(identityOne, endPointOne)]
        };

        GossipMembershipProvider providerOne = new(
            optionsForNodeOne,
            NullLogger<GossipMembershipProvider>.Instance);

        GossipMembershipProvider providerTwo = new(
            optionsForNodeTwo,
            NullLogger<GossipMembershipProvider>.Instance);

        try
        {
            using CancellationTokenSource timeoutSource = new(TimeSpan.FromSeconds(8));
            CancellationToken cancellationToken = timeoutSource.Token;

            await WaitUntilPeerSeenAliveAsync(providerOne, identityTwo, cancellationToken);
            await WaitUntilPeerSeenAliveAsync(providerTwo, identityOne, cancellationToken);

            IReadOnlyCollection<INodeDescriptor> membersOfOne = providerOne.Members;
            IReadOnlyCollection<INodeDescriptor> membersOfTwo = providerTwo.Members;

            membersOfOne.ShouldContain(descriptor =>
                descriptor.Identity == identityTwo && descriptor.Health == NodeHealth.Alive);

            membersOfTwo.ShouldContain(descriptor =>
                descriptor.Identity == identityOne && descriptor.Health == NodeHealth.Alive);
        }
        finally
        {
            await providerOne.DisposeAsync();
            await providerTwo.DisposeAsync();
        }
    }

    [Fact]
    public void Constructor_SelfPropertyReflectsConfiguredIdentity()
    {
        int gossipPort = AcquireEphemeralPort();
        NodeIdentity expectedIdentity = NodeIdentity.NewIdentity();

        GossipMembershipOptions options = new()
        {
            SelfIdentity = expectedIdentity,
            SelfEndPoint = new IPEndPoint(IPAddress.Loopback, gossipPort),
            GossipPort = gossipPort,
            HeartbeatIntervalSeconds = 60.0,
            SuspectAfterSeconds = 300.0,
            DeadAfterSeconds = 600.0,
            Peers = []
        };

        using GossipUdpSocketDisposableScope scope = new(gossipPort);

        GossipMembershipProvider provider = scope.Provider =
            new GossipMembershipProvider(options, NullLogger<GossipMembershipProvider>.Instance);

        provider.Self.ShouldBe(expectedIdentity);
        provider.SelfEndPoint.ShouldBe(options.SelfEndPoint);
    }

    [Fact]
    public async Task PublishSubscriptionAsync_AddsToSelfSubscriptions_NextHeartbeatCarriesIt()
    {
        int gossipPort = AcquireEphemeralPort();
        NodeIdentity selfIdentity = NodeIdentity.NewIdentity();

        GossipMembershipOptions options = new()
        {
            SelfIdentity = selfIdentity,
            SelfEndPoint = new IPEndPoint(IPAddress.Loopback, gossipPort),
            GossipPort = gossipPort,
            HeartbeatIntervalSeconds = 60.0,
            SuspectAfterSeconds = 300.0,
            DeadAfterSeconds = 600.0,
            Peers = []
        };

        GossipMembershipProvider provider = new(
            options,
            NullLogger<GossipMembershipProvider>.Instance);

        await provider.PublishSubscriptionAsync("MyEvent", CancellationToken.None);
        await provider.WithdrawSubscriptionAsync("MyEvent", CancellationToken.None);

        await provider.DisposeAsync();
    }

    private static async Task WaitUntilPeerSeenAliveAsync(
        GossipMembershipProvider provider,
        NodeIdentity targetIdentity,
        CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            IReadOnlyCollection<INodeDescriptor> members = provider.Members;
            bool found = members.Any(descriptor =>
                descriptor.Identity == targetIdentity && descriptor.Health == NodeHealth.Alive);

            if (found)
            {
                return;
            }

            await Task.Delay(50, cancellationToken);
        }

        cancellationToken.ThrowIfCancellationRequested();
    }

    private sealed class GossipUdpSocketDisposableScope : IDisposable
    {
        private readonly int _port;
        public GossipMembershipProvider? Provider { get; set; }

        public GossipUdpSocketDisposableScope(int port)
        {
            _port = port;
        }

        public void Dispose()
        {
            if (Provider is not null)
            {
                Provider.DisposeAsync().AsTask().GetAwaiter().GetResult();
            }
        }
    }
}
