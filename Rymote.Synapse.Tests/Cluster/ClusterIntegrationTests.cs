using System.Net;
using MessagePack;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;
using Rymote.Synapse.Cluster.Static;
using Rymote.Synapse.Dispatch;
using Rymote.Synapse.Serialization;
using Rymote.Synapse.Serialization.MessagePack;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Cluster;

public class ClusterIntegrationTests
{
    [MessagePackObject(keyAsPropertyName: true)]
    public sealed record DemoEvent(string Value);

    [Fact]
    public async Task TwoNodes_ConnectionsEstablished()
    {
        IPEndPoint endpointA = ClusterTestHarness.GetEphemeralEndpoint();
        IPEndPoint endpointB = ClusterTestHarness.GetEphemeralEndpoint();
        NodeIdentity identityA = NodeIdentity.NewIdentity();
        NodeIdentity identityB = NodeIdentity.NewIdentity();

        await using ServiceProvider providerA = ClusterTestHarness.BuildNode(
            identityA, endpointA,
            [new StaticPeerDescriptor(identityB, endpointB)]);
        await using ServiceProvider providerB = ClusterTestHarness.BuildNode(
            identityB, endpointB,
            [new StaticPeerDescriptor(identityA, endpointA)]);

        bool connectedAToB = await ClusterTestHarness.WaitForConnectionAsync(
            providerA, identityB, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        bool connectedBToA = await ClusterTestHarness.WaitForConnectionAsync(
            providerB, identityA, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        connectedAToB.ShouldBeTrue("Node A should connect to Node B");
        connectedBToA.ShouldBeTrue("Node B should connect to Node A");
    }

    [Fact]
    public async Task ClusterNotRegistered_LocalBusUnchanged()
    {
        ServiceCollection services = new();
        services.AddLogging();
        services.AddSingleton<Microsoft.Extensions.Logging.ILoggerFactory>(NullLoggerFactory.Instance);

        services.AddSynapse()
            .UseMessagePackSerialization()
            .ConfigureMessageType<DemoEvent>(messageTypeOptions =>
                messageTypeOptions.Dispatch = new DispatchPolicy.Synchronous());

        await using ServiceProvider provider = services.BuildServiceProvider();
        provider.ActivateSynapse();

        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();
        string? received = null;
        Subscription subscription = bus.Subscribe<DemoEvent>((envelope, context, ct) =>
        {
            received = envelope.Payload.Value;
            return Task.CompletedTask;
        });

        await bus.PublishAsync(new DemoEvent("hello"), cancellationToken: TestContext.Current.CancellationToken);

        received.ShouldBe("hello");
        await subscription.DisposeAsync();
    }

    [Fact]
    public async Task FireAndForget_AcrossNodes_MessageDelivered()
    {
        IPEndPoint endpointA = ClusterTestHarness.GetEphemeralEndpoint();
        IPEndPoint endpointB = ClusterTestHarness.GetEphemeralEndpoint();
        NodeIdentity identityA = NodeIdentity.NewIdentity();
        NodeIdentity identityB = NodeIdentity.NewIdentity();

        await using ServiceProvider providerA = ClusterTestHarness.BuildNode(
            identityA, endpointA,
            [new StaticPeerDescriptor(identityB, endpointB)],
            busBuilder => busBuilder.ConfigureMessageType<DemoEvent>(messageTypeOptions =>
                messageTypeOptions.Dispatch = new DispatchPolicy.FireAndForget()));

        await using ServiceProvider providerB = ClusterTestHarness.BuildNode(
            identityB, endpointB,
            [new StaticPeerDescriptor(identityA, endpointA)],
            busBuilder => busBuilder.ConfigureMessageType<DemoEvent>(messageTypeOptions =>
                messageTypeOptions.Dispatch = new DispatchPolicy.FireAndForget()));

        bool connectedAToB = await ClusterTestHarness.WaitForConnectionAsync(
            providerA, identityB, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        bool connectedBToA = await ClusterTestHarness.WaitForConnectionAsync(
            providerB, identityA, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        connectedAToB.ShouldBeTrue();
        connectedBToA.ShouldBeTrue();

        ISynapseBus busB = providerB.GetRequiredService<ISynapseBus>();

        TaskCompletionSource<string> receivedTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

        Subscription subscriptionOnB = busB.Subscribe<DemoEvent>((envelope, context, ct) =>
        {
            receivedTcs.TrySetResult(envelope.Payload.Value);
            return Task.CompletedTask;
        });

        await Task.Delay(200, TestContext.Current.CancellationToken);

        ISynapseBus busA = providerA.GetRequiredService<ISynapseBus>();
        await busA.PublishAsync(new DemoEvent("cross-node-fire-and-forget"),
            cancellationToken: TestContext.Current.CancellationToken);

        string receivedOnB = await receivedTcs.Task.WaitAsync(
            TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        receivedOnB.ShouldBe("cross-node-fire-and-forget");

        await subscriptionOnB.DisposeAsync();
    }

    [Fact]
    public async Task SubscriptionPropagation_PeerSeesRemoteSubscription()
    {
        IPEndPoint endpointA = ClusterTestHarness.GetEphemeralEndpoint();
        IPEndPoint endpointB = ClusterTestHarness.GetEphemeralEndpoint();
        NodeIdentity identityA = NodeIdentity.NewIdentity();
        NodeIdentity identityB = NodeIdentity.NewIdentity();

        await using ServiceProvider providerA = ClusterTestHarness.BuildNode(
            identityA, endpointA,
            [new StaticPeerDescriptor(identityB, endpointB)],
            busBuilder => busBuilder.ConfigureMessageType<DemoEvent>(messageTypeOptions =>
                messageTypeOptions.Dispatch = new DispatchPolicy.FireAndForget()));

        await using ServiceProvider providerB = ClusterTestHarness.BuildNode(
            identityB, endpointB,
            [new StaticPeerDescriptor(identityA, endpointA)],
            busBuilder => busBuilder.ConfigureMessageType<DemoEvent>(messageTypeOptions =>
                messageTypeOptions.Dispatch = new DispatchPolicy.FireAndForget()));

        bool connectedAToB = await ClusterTestHarness.WaitForConnectionAsync(
            providerA, identityB, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        bool connectedBToA = await ClusterTestHarness.WaitForConnectionAsync(
            providerB, identityA, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        connectedAToB.ShouldBeTrue();
        connectedBToA.ShouldBeTrue();

        ISynapseBus busB = providerB.GetRequiredService<ISynapseBus>();
        Subscription subscriptionOnB = busB.Subscribe<DemoEvent>((envelope, context, ct) => Task.CompletedTask);

        await Task.Delay(300, TestContext.Current.CancellationToken);

        ClusterManager managerA = providerA.GetRequiredService<ClusterManager>();
        ITypeRegistry typeRegistryA = providerA.GetRequiredService<ITypeRegistry>();
        string typeName = typeRegistryA.GetTypeName(typeof(DemoEvent));

        System.Collections.Immutable.ImmutableHashSet<NodeIdentity> interested =
            managerA.InterestTable.GetInterested(typeName);

        interested.ShouldContain(identityB);

        await subscriptionOnB.DisposeAsync();
    }

    [Fact]
    public async Task Synchronous_AcrossNodes_AckReceivedAndNoException()
    {
        IPEndPoint endpointA = ClusterTestHarness.GetEphemeralEndpoint();
        IPEndPoint endpointB = ClusterTestHarness.GetEphemeralEndpoint();
        NodeIdentity identityA = NodeIdentity.NewIdentity();
        NodeIdentity identityB = NodeIdentity.NewIdentity();

        await using ServiceProvider providerA = ClusterTestHarness.BuildNode(
            identityA, endpointA,
            [new StaticPeerDescriptor(identityB, endpointB)]);

        await using ServiceProvider providerB = ClusterTestHarness.BuildNode(
            identityB, endpointB,
            [new StaticPeerDescriptor(identityA, endpointA)]);

        bool connectedAToB = await ClusterTestHarness.WaitForConnectionAsync(
            providerA, identityB, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        bool connectedBToA = await ClusterTestHarness.WaitForConnectionAsync(
            providerB, identityA, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        connectedAToB.ShouldBeTrue();
        connectedBToA.ShouldBeTrue();

        ISynapseBus busB = providerB.GetRequiredService<ISynapseBus>();

        TaskCompletionSource<string> receivedTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Subscription subscriptionOnB = busB.Subscribe<DemoEvent>((envelope, context, ct) =>
        {
            receivedTcs.TrySetResult(envelope.Payload.Value);
            return Task.CompletedTask;
        });

        await Task.Delay(200, TestContext.Current.CancellationToken);

        ISynapseBus busA = providerA.GetRequiredService<ISynapseBus>();
        await Should.NotThrowAsync(async () =>
            await busA.PublishAsync(new DemoEvent("synchronous-cross-node"),
                cancellationToken: TestContext.Current.CancellationToken));

        string receivedValue = await receivedTcs.Task.WaitAsync(
            TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        receivedValue.ShouldBe("synchronous-cross-node");

        await subscriptionOnB.DisposeAsync();
    }

    [Fact]
    public async Task PartitionKey_Routing_ConsistentlyRoutesToSamePeer()
    {
        IPEndPoint endpointA = ClusterTestHarness.GetEphemeralEndpoint();
        IPEndPoint endpointB = ClusterTestHarness.GetEphemeralEndpoint();
        IPEndPoint endpointC = ClusterTestHarness.GetEphemeralEndpoint();
        NodeIdentity identityA = NodeIdentity.NewIdentity();
        NodeIdentity identityB = NodeIdentity.NewIdentity();
        NodeIdentity identityC = NodeIdentity.NewIdentity();

        await using ServiceProvider providerA = ClusterTestHarness.BuildNode(
            identityA, endpointA,
            [new StaticPeerDescriptor(identityB, endpointB), new StaticPeerDescriptor(identityC, endpointC)],
            busBuilder => busBuilder.ConfigureMessageType<DemoEvent>(messageTypeOptions =>
                messageTypeOptions.Dispatch = new DispatchPolicy.FireAndForget()));

        await using ServiceProvider providerB = ClusterTestHarness.BuildNode(
            identityB, endpointB,
            [new StaticPeerDescriptor(identityA, endpointA), new StaticPeerDescriptor(identityC, endpointC)],
            busBuilder => busBuilder.ConfigureMessageType<DemoEvent>(messageTypeOptions =>
                messageTypeOptions.Dispatch = new DispatchPolicy.FireAndForget()));

        await using ServiceProvider providerC = ClusterTestHarness.BuildNode(
            identityC, endpointC,
            [new StaticPeerDescriptor(identityA, endpointA), new StaticPeerDescriptor(identityB, endpointB)],
            busBuilder => busBuilder.ConfigureMessageType<DemoEvent>(messageTypeOptions =>
                messageTypeOptions.Dispatch = new DispatchPolicy.FireAndForget()));

        await ClusterTestHarness.WaitForConnectionAsync(providerA, identityB, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await ClusterTestHarness.WaitForConnectionAsync(providerA, identityC, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        int receivedByB = 0;
        int receivedByC = 0;

        ISynapseBus busB = providerB.GetRequiredService<ISynapseBus>();
        ISynapseBus busC = providerC.GetRequiredService<ISynapseBus>();

        Subscription subscriptionOnB = busB.Subscribe<DemoEvent>((envelope, context, ct) =>
        {
            Interlocked.Increment(ref receivedByB);
            return Task.CompletedTask;
        });

        Subscription subscriptionOnC = busC.Subscribe<DemoEvent>((envelope, context, ct) =>
        {
            Interlocked.Increment(ref receivedByC);
            return Task.CompletedTask;
        });

        await Task.Delay(500, TestContext.Current.CancellationToken);

        ISynapseBus busA = providerA.GetRequiredService<ISynapseBus>();
        string partitionKey = "consistent-partition-key";

        for (int iteration = 0; iteration < 5; iteration++)
        {
            await busA.PublishAsync(
                new DemoEvent($"event-{iteration}"),
                new PublishOptions { PartitionKey = partitionKey },
                TestContext.Current.CancellationToken);
        }

        await Task.Delay(500, TestContext.Current.CancellationToken);

        (receivedByB == 0 || receivedByC == 0).ShouldBeTrue(
            $"All 5 events with the same partition key should route to the same node, but B={receivedByB} C={receivedByC}");
        (receivedByB + receivedByC).ShouldBe(5);

        await subscriptionOnB.DisposeAsync();
        await subscriptionOnC.DisposeAsync();
    }

    [Fact]
    public async Task AtLeastOnce_PeerDisconnectReconnect_MessageDelivered()
    {
        IPEndPoint endpointA = ClusterTestHarness.GetEphemeralEndpoint();
        IPEndPoint endpointB = ClusterTestHarness.GetEphemeralEndpoint();
        NodeIdentity identityA = NodeIdentity.NewIdentity();
        NodeIdentity identityB = NodeIdentity.NewIdentity();
        string dataDirectoryA = Path.Combine(Path.GetTempPath(),
            "synapse-e2e-" + Guid.NewGuid().ToString("N"));
        string dataDirectoryB = Path.Combine(Path.GetTempPath(),
            "synapse-e2e-" + Guid.NewGuid().ToString("N"));
        try
        {
            ServiceProvider providerA = ClusterTestHarness.BuildNode(
                identityA, endpointA,
                [new StaticPeerDescriptor(identityB, endpointB)],
                busBuilder => busBuilder.ConfigureMessageType<DemoEvent>(messageTypeOptions =>
                    messageTypeOptions.Dispatch = new DispatchPolicy.AtLeastOnce(
                        MaxAttempts: 10,
                        Backoff: BackoffPolicy.Constant(TimeSpan.FromMilliseconds(100)),
                        DeadLetter: new DeadLetterDestination.Channel("dead.events"))),
                fileDataDirectory: dataDirectoryA);

            ServiceProvider providerB = ClusterTestHarness.BuildNode(
                identityB, endpointB,
                [new StaticPeerDescriptor(identityA, endpointA)],
                busBuilder => busBuilder.ConfigureMessageType<DemoEvent>(messageTypeOptions =>
                    messageTypeOptions.Dispatch = new DispatchPolicy.AtLeastOnce(
                        MaxAttempts: 10,
                        Backoff: BackoffPolicy.Constant(TimeSpan.FromMilliseconds(100)),
                        DeadLetter: new DeadLetterDestination.Channel("dead.events"))),
                fileDataDirectory: dataDirectoryB);

            (await ClusterTestHarness.WaitForConnectionAsync(providerA, identityB, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken)).ShouldBeTrue();
            (await ClusterTestHarness.WaitForConnectionAsync(providerB, identityA, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken)).ShouldBeTrue();

            List<string> receivedOnB = [];
            ISynapseBus busB = providerB.GetRequiredService<ISynapseBus>();
            Subscription subscriptionB = busB.Subscribe<DemoEvent>((envelope, context, cancellationToken) =>
            {
                lock (receivedOnB) receivedOnB.Add(envelope.Payload.Value);
                return Task.CompletedTask;
            });

            ISynapseBus busA = providerA.GetRequiredService<ISynapseBus>();

            await Task.Delay(500, TestContext.Current.CancellationToken);

            await busA.PublishAsync(new DemoEvent("hello-1"), cancellationToken: TestContext.Current.CancellationToken);

            DateTimeOffset deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(5);
            while (DateTimeOffset.UtcNow < deadline)
            {
                lock (receivedOnB)
                {
                    if (receivedOnB.Contains("hello-1")) break;
                }
                await Task.Delay(50, TestContext.Current.CancellationToken);
            }
            lock (receivedOnB) receivedOnB.ShouldContain("hello-1");

            // Simulate a crash by disposing the provider without cleanly unsubscribing first.
            // This prevents A from receiving an explicit unsubscription notification,
            // so A continues buffering AtLeastOnce messages for B.
            await providerB.DisposeAsync();
            _ = subscriptionB; // subscription is now defunct but we don't call DisposeAsync on it

            await busA.PublishAsync(new DemoEvent("hello-2"), cancellationToken: TestContext.Current.CancellationToken);

            await Task.Delay(500, TestContext.Current.CancellationToken);

            providerB = ClusterTestHarness.BuildNode(
                identityB, endpointB,
                [new StaticPeerDescriptor(identityA, endpointA)],
                busBuilder => busBuilder.ConfigureMessageType<DemoEvent>(messageTypeOptions =>
                    messageTypeOptions.Dispatch = new DispatchPolicy.AtLeastOnce(
                        MaxAttempts: 10,
                        Backoff: BackoffPolicy.Constant(TimeSpan.FromMilliseconds(100)),
                        DeadLetter: new DeadLetterDestination.Channel("dead.events"))),
                fileDataDirectory: dataDirectoryB);

            List<string> receivedOnB2 = [];
            ISynapseBus busB2 = providerB.GetRequiredService<ISynapseBus>();
            Subscription subscriptionB2 = busB2.Subscribe<DemoEvent>((envelope, context, cancellationToken) =>
            {
                lock (receivedOnB2) receivedOnB2.Add(envelope.Payload.Value);
                return Task.CompletedTask;
            });

            (await ClusterTestHarness.WaitForConnectionAsync(providerB, identityA, TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken)).ShouldBeTrue();

            deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(15);
            while (DateTimeOffset.UtcNow < deadline)
            {
                lock (receivedOnB2)
                {
                    if (receivedOnB2.Contains("hello-2")) break;
                }
                await Task.Delay(100, TestContext.Current.CancellationToken);
            }
            lock (receivedOnB2) receivedOnB2.ShouldContain("hello-2");

            await subscriptionB2.DisposeAsync();
            await providerA.DisposeAsync();
            await providerB.DisposeAsync();
        }
        finally
        {
            try { Directory.Delete(dataDirectoryA, recursive: true); } catch { }
            try { Directory.Delete(dataDirectoryB, recursive: true); } catch { }
        }
    }
}
