using System.Net;
using Microsoft.Extensions.Logging.Abstractions;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;
using Rymote.Synapse.Cluster.Redis;
using Rymote.Synapse.Cluster.Redis.Internal;
using Shouldly;
using StackExchange.Redis;
using Xunit;

namespace Rymote.Synapse.Tests.Cluster.Redis;

public class RedisMembershipProviderTests
{
    private static ConnectionMultiplexer? TryConnectToLocalRedis()
    {
        try
        {
            ConfigurationOptions configuration = ConfigurationOptions.Parse(
                "localhost:6379,abortConnect=false,connectTimeout=500,syncTimeout=500");
            ConnectionMultiplexer multiplexer = ConnectionMultiplexer.Connect(configuration);
            if (!multiplexer.IsConnected)
            {
                multiplexer.Dispose();
                return null;
            }

            return multiplexer;
        }
        catch
        {
            return null;
        }
    }

    private static RedisMembershipOptions BuildOptions(
        NodeIdentity identity,
        int port,
        string clusterName = "test-integration")
    {
        return new RedisMembershipOptions
        {
            ConfigurationString = "localhost:6379",
            ClusterName = clusterName,
            SelfIdentity = identity,
            SelfEndPoint = new IPEndPoint(IPAddress.Loopback, port),
            HeartbeatIntervalSeconds = 60,
            HeartbeatTtlSeconds = 120
        };
    }

    [Fact]
    public async Task Members_AfterPeerRegisters_IncludesPeer()
    {
        using ConnectionMultiplexer? redisCheck = TryConnectToLocalRedis();
        Assert.SkipWhen(redisCheck is null, "Redis not available on localhost:6379");
        redisCheck!.Dispose();

        string clusterName = $"test-{Guid.NewGuid():N}";
        NodeIdentity selfIdentity = NodeIdentity.NewIdentity();
        NodeIdentity peerIdentity = NodeIdentity.NewIdentity();

        RedisMembershipOptions selfOptions = BuildOptions(selfIdentity, 8501, clusterName);
        RedisMembershipOptions peerOptions = BuildOptions(peerIdentity, 8502, clusterName);

        ConfigurationOptions selfRedisConfig = ConfigurationOptions.Parse(selfOptions.ConfigurationString);
        selfRedisConfig.AbortOnConnectFail = false;
        IConnectionMultiplexer selfMultiplexer = ConnectionMultiplexer.Connect(selfRedisConfig);

        ConfigurationOptions peerRedisConfig = ConfigurationOptions.Parse(peerOptions.ConfigurationString);
        peerRedisConfig.AbortOnConnectFail = false;
        IConnectionMultiplexer peerMultiplexer = ConnectionMultiplexer.Connect(peerRedisConfig);

        await using RedisMembershipProvider selfProvider = new(
            selfOptions,
            selfMultiplexer,
            NullLogger<RedisMembershipProvider>.Instance);

        await using RedisMembershipProvider peerProvider = new(
            peerOptions,
            peerMultiplexer,
            NullLogger<RedisMembershipProvider>.Instance);

        await Task.Delay(TimeSpan.FromMilliseconds(300), TestContext.Current.CancellationToken);

        IReadOnlyCollection<INodeDescriptor> selfMembers = selfProvider.Members;
        selfMembers.ShouldContain(member => member.Identity.Value == peerIdentity.Value);
    }

    [Fact]
    public async Task Members_AfterPeerLeaves_DoesNotIncludePeer()
    {
        using ConnectionMultiplexer? redisCheck = TryConnectToLocalRedis();
        Assert.SkipWhen(redisCheck is null, "Redis not available on localhost:6379");
        redisCheck!.Dispose();

        string clusterName = $"test-{Guid.NewGuid():N}";
        NodeIdentity selfIdentity = NodeIdentity.NewIdentity();
        NodeIdentity peerIdentity = NodeIdentity.NewIdentity();

        RedisMembershipOptions selfOptions = BuildOptions(selfIdentity, 8503, clusterName);
        RedisMembershipOptions peerOptions = BuildOptions(peerIdentity, 8504, clusterName);

        ConfigurationOptions selfRedisConfig = ConfigurationOptions.Parse(selfOptions.ConfigurationString);
        selfRedisConfig.AbortOnConnectFail = false;
        IConnectionMultiplexer selfMultiplexer = ConnectionMultiplexer.Connect(selfRedisConfig);

        ConfigurationOptions peerRedisConfig = ConfigurationOptions.Parse(peerOptions.ConfigurationString);
        peerRedisConfig.AbortOnConnectFail = false;
        IConnectionMultiplexer peerMultiplexer = ConnectionMultiplexer.Connect(peerRedisConfig);

        await using RedisMembershipProvider selfProvider = new(
            selfOptions,
            selfMultiplexer,
            NullLogger<RedisMembershipProvider>.Instance);

        RedisMembershipProvider peerProvider = new(
            peerOptions,
            peerMultiplexer,
            NullLogger<RedisMembershipProvider>.Instance);

        await Task.Delay(TimeSpan.FromMilliseconds(300), TestContext.Current.CancellationToken);

        selfProvider.Members.ShouldContain(member => member.Identity.Value == peerIdentity.Value);

        await peerProvider.DisposeAsync();
        await Task.Delay(TimeSpan.FromMilliseconds(500), TestContext.Current.CancellationToken);

        MembersCache membersCache = (MembersCache)typeof(RedisMembershipProvider)
            .GetField("_membersCache", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
            .GetValue(selfProvider)!;
        await membersCache.RefreshAsync();

        selfProvider.Members.ShouldNotContain(member => member.Identity.Value == peerIdentity.Value);
    }

    [Fact]
    public async Task PublishSubscriptionAsync_BroadcastsToObservers()
    {
        using ConnectionMultiplexer? redisCheck = TryConnectToLocalRedis();
        Assert.SkipWhen(redisCheck is null, "Redis not available on localhost:6379");
        redisCheck!.Dispose();

        string clusterName = $"test-{Guid.NewGuid():N}";
        NodeIdentity selfIdentity = NodeIdentity.NewIdentity();
        NodeIdentity peerIdentity = NodeIdentity.NewIdentity();

        RedisMembershipOptions selfOptions = BuildOptions(selfIdentity, 8505, clusterName);
        RedisMembershipOptions peerOptions = BuildOptions(peerIdentity, 8506, clusterName);

        ConfigurationOptions selfRedisConfig = ConfigurationOptions.Parse(selfOptions.ConfigurationString);
        selfRedisConfig.AbortOnConnectFail = false;
        IConnectionMultiplexer selfMultiplexer = ConnectionMultiplexer.Connect(selfRedisConfig);

        ConfigurationOptions peerRedisConfig = ConfigurationOptions.Parse(peerOptions.ConfigurationString);
        peerRedisConfig.AbortOnConnectFail = false;
        IConnectionMultiplexer peerMultiplexer = ConnectionMultiplexer.Connect(peerRedisConfig);

        await using RedisMembershipProvider selfProvider = new(
            selfOptions,
            selfMultiplexer,
            NullLogger<RedisMembershipProvider>.Instance);

        await using RedisMembershipProvider peerProvider = new(
            peerOptions,
            peerMultiplexer,
            NullLogger<RedisMembershipProvider>.Instance);

        await Task.Delay(TimeSpan.FromMilliseconds(300), TestContext.Current.CancellationToken);

        List<MembershipChange> observedChanges = [];
        using IDisposable observerSubscription = peerProvider.Changes.Subscribe(
            new MembershipChangeCollector(observedChanges));

        await selfProvider.PublishSubscriptionAsync(
            "Rymote.Synapse.Tests.SomeEvent",
            TestContext.Current.CancellationToken);
        await Task.Delay(TimeSpan.FromMilliseconds(500), TestContext.Current.CancellationToken);

        observedChanges.ShouldContain(change =>
            change.Kind == Rymote.Synapse.Cluster.MembershipChangeKind.Updated &&
            change.Node.Identity.Value == selfIdentity.Value);
    }

    [Fact]
    public void Self_ReturnsConfiguredIdentity()
    {
        NodeIdentity identity = NodeIdentity.NewIdentity();
        RedisMembershipOptions options = BuildOptions(identity, 8507);

        ConfigurationOptions redisConfig = ConfigurationOptions.Parse(options.ConfigurationString);
        redisConfig.AbortOnConnectFail = false;

        IConnectionMultiplexer multiplexer = ConnectionMultiplexer.Connect(redisConfig);
        RedisMembershipProvider provider = new(
            options,
            multiplexer,
            NullLogger<RedisMembershipProvider>.Instance);

        provider.Self.ShouldBe(identity);

        _ = provider.DisposeAsync().AsTask();
    }

    private sealed class MembershipChangeCollector : IObserver<MembershipChange>
    {
        private readonly List<MembershipChange> _changes;

        public MembershipChangeCollector(List<MembershipChange> changes)
        {
            _changes = changes;
        }

        public void OnNext(MembershipChange value) => _changes.Add(value);
        public void OnError(Exception error) { }
        public void OnCompleted() { }
    }
}
