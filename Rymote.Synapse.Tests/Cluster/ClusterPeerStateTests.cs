using System.Net;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Rymote.Synapse.Cluster;
using Rymote.Synapse.Cluster.Peer;
using Rymote.Synapse.Networking;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Cluster;

public class ClusterPeerStateTests
{
    [Fact]
    public async Task InitialState_IsInitial()
    {
        ITransport transport = Substitute.For<ITransport>();
        ClusterPeer peer = new(
            NodeIdentity.NewIdentity(),
            new IPEndPoint(IPAddress.Loopback, 9000),
            isInitiator: true,
            transport,
            new ClusterOptions(),
            NullLogger<ClusterPeer>.Instance);

        peer.State.ShouldBe(ClusterPeerState.Initial);
        await peer.DisposeAsync();
    }

    [Fact]
    public async Task ConnectAttempt_Fails_TransitionsToReconnecting()
    {
        ITransport transport = Substitute.For<ITransport>();
        transport.ConnectAsync(Arg.Any<EndPoint>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromException<IConnection>(new InvalidOperationException("simulated")));

        ClusterPeer peer = new(
            NodeIdentity.NewIdentity(),
            new IPEndPoint(IPAddress.Loopback, 9000),
            isInitiator: true,
            transport,
            new ClusterOptions { InitialReconnectDelay = TimeSpan.FromMilliseconds(10) },
            NullLogger<ClusterPeer>.Instance);

        await peer.StartAsync(TestContext.Current.CancellationToken);
        await Task.Delay(50, TestContext.Current.CancellationToken);

        peer.State.ShouldBeOneOf(ClusterPeerState.Reconnecting, ClusterPeerState.Connecting);
        await peer.DisposeAsync();
    }

    [Fact]
    public async Task ExceedsMaxReconnectAttempts_TransitionsToDead()
    {
        ITransport transport = Substitute.For<ITransport>();
        transport.ConnectAsync(Arg.Any<EndPoint>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromException<IConnection>(new InvalidOperationException("permanent")));

        ClusterPeer peer = new(
            NodeIdentity.NewIdentity(),
            new IPEndPoint(IPAddress.Loopback, 9000),
            isInitiator: true,
            transport,
            new ClusterOptions
            {
                InitialReconnectDelay = TimeSpan.FromMilliseconds(5),
                MaxReconnectDelay = TimeSpan.FromMilliseconds(5),
                MaxReconnectAttempts = 2
            },
            NullLogger<ClusterPeer>.Instance);

        await peer.StartAsync(TestContext.Current.CancellationToken);
        await Task.Delay(200, TestContext.Current.CancellationToken);

        peer.State.ShouldBe(ClusterPeerState.Dead);
        await peer.DisposeAsync();
    }
}
