namespace Rymote.Synapse.Tests.Networking.Tcp;

using System.Net;
using System.Net.Sockets;
using global::Rymote.Synapse.Net.Configuration;
using global::Rymote.Synapse.Net.Tcp;
using global::Rymote.Synapse.Networking;
using Microsoft.Extensions.Logging.Abstractions;
using Shouldly;
using Xunit;

public class TcpTransportTests
{
    private static IPEndPoint GetEphemeralEndpoint()
    {
        TcpListener probe = new(IPAddress.Loopback, 0);
        probe.Start();
        int port = ((IPEndPoint)probe.LocalEndpoint).Port;
        probe.Stop();
        return new IPEndPoint(IPAddress.Loopback, port);
    }

    private static (TcpTransport server, TcpTransport client, NodeIdentity serverId, NodeIdentity clientId) NewPair()
    {
        var serverCert = TestCertificates.GenerateEphemeral("CN=server");
        var clientCert = TestCertificates.GenerateEphemeral("CN=client");
        bool AlwaysValid(object sender, System.Security.Cryptography.X509Certificates.X509Certificate? certificate,
            System.Security.Cryptography.X509Certificates.X509Chain? chain,
            System.Net.Security.SslPolicyErrors errors) => true;

#pragma warning disable CA5359 // Accept any certificate in test — ephemeral self-signed certs cannot satisfy chain validation
        TcpTransportOptions serverOptions = new()
        {
            ServerCertificate = serverCert,
            ClientCertificate = clientCert,
            CertificateValidationCallback = AlwaysValid,
            HandshakeTimeout = TimeSpan.FromSeconds(5)
        };
        TcpTransportOptions clientOptions = new()
        {
            ServerCertificate = serverCert,
            ClientCertificate = clientCert,
            CertificateValidationCallback = AlwaysValid,
            HandshakeTimeout = TimeSpan.FromSeconds(5)
        };
#pragma warning restore CA5359

        NodeIdentity serverIdentity = NodeIdentity.NewIdentity();
        NodeIdentity clientIdentity = NodeIdentity.NewIdentity();

        TcpTransport server = new(serverOptions, serverIdentity, NullLoggerFactory.Instance);
        TcpTransport client = new(clientOptions, clientIdentity, NullLoggerFactory.Instance);
        return (server, client, serverIdentity, clientIdentity);
    }

    [Fact]
    public async Task ListenAndConnect_HandshakeCompletes_RemoteIdentitySet()
    {
        IPEndPoint endpoint = GetEphemeralEndpoint();
        var (server, client, serverId, clientId) = NewPair();

        await using IListener listener = await server.ListenAsync(endpoint, TestContext.Current.CancellationToken);

        Task<IConnection> serverConnectTask = Task.Run(async () =>
        {
            await foreach (IConnection connection in listener.AcceptAsync(TestContext.Current.CancellationToken))
            {
                return connection;
            }
            throw new InvalidOperationException("No connection accepted.");
        });

        await using IConnection clientConnection = await client.ConnectAsync(endpoint, TestContext.Current.CancellationToken);
        await using IConnection serverConnection =
            await serverConnectTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        clientConnection.RemoteIdentity.ShouldBe(serverId);
        serverConnection.RemoteIdentity.ShouldBe(clientId);
    }

    [Fact]
    public async Task OpenStream_SendReceive_RoundTrips()
    {
        IPEndPoint endpoint = GetEphemeralEndpoint();
        var (server, client, _, _) = NewPair();

        await using IListener listener = await server.ListenAsync(endpoint, TestContext.Current.CancellationToken);

        Task<IConnection> serverConnectTask = Task.Run(async () =>
        {
            await foreach (IConnection connection in listener.AcceptAsync(TestContext.Current.CancellationToken))
            {
                return connection;
            }
            throw new InvalidOperationException("No connection accepted.");
        });

        await using IConnection clientConnection = await client.ConnectAsync(endpoint, TestContext.Current.CancellationToken);
        await using IConnection serverConnection =
            await serverConnectTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        await using IStream clientStream = await clientConnection.OpenStreamAsync(TestContext.Current.CancellationToken);
        await clientStream.SendAsync(new byte[] { 1, 2, 3, 4, 5 }, FrameKind.Data, TestContext.Current.CancellationToken);

        IStream? serverStream = null;
        await foreach (IStream stream in serverConnection.AcceptStreamsAsync(TestContext.Current.CancellationToken))
        {
            serverStream = stream;
            break;
        }
        serverStream.ShouldNotBeNull();

        Frame? receivedFrame = null;
        using CancellationTokenSource readCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        readCts.CancelAfter(TimeSpan.FromSeconds(2));
        try
        {
            await foreach (Frame frame in serverStream.ReceiveAsync(readCts.Token))
            {
                receivedFrame = frame;
                break;
            }
        }
        catch (OperationCanceledException) { }

        receivedFrame.ShouldNotBeNull();
        receivedFrame.Value.Payload.ToArray().ShouldBe(new byte[] { 1, 2, 3, 4, 5 });
        await serverStream.DisposeAsync();
    }

    [Fact]
    public async Task MultipleStreams_IsolatedSendsAndReceives()
    {
        IPEndPoint endpoint = GetEphemeralEndpoint();
        var (server, client, _, _) = NewPair();

        await using IListener listener = await server.ListenAsync(endpoint, TestContext.Current.CancellationToken);

        Task<IConnection> serverConnectTask = Task.Run(async () =>
        {
            await foreach (IConnection connection in listener.AcceptAsync(TestContext.Current.CancellationToken))
            {
                return connection;
            }
            throw new InvalidOperationException();
        });

        await using IConnection clientConnection = await client.ConnectAsync(endpoint, TestContext.Current.CancellationToken);
        await using IConnection serverConnection =
            await serverConnectTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        await using IStream streamA = await clientConnection.OpenStreamAsync(TestContext.Current.CancellationToken);
        await using IStream streamB = await clientConnection.OpenStreamAsync(TestContext.Current.CancellationToken);
        streamA.Id.ShouldNotBe(streamB.Id);

        await streamA.SendAsync(new byte[] { 1 }, FrameKind.Data, TestContext.Current.CancellationToken);
        await streamB.SendAsync(new byte[] { 2 }, FrameKind.Data, TestContext.Current.CancellationToken);

        Dictionary<uint, byte> receivedByStream = new();
        using CancellationTokenSource readCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        readCts.CancelAfter(TimeSpan.FromSeconds(3));

        List<Task> consumers = new();
        await foreach (IStream serverStream in serverConnection.AcceptStreamsAsync(readCts.Token))
        {
            consumers.Add(Task.Run(async () =>
            {
                await foreach (Frame frame in serverStream.ReceiveAsync(readCts.Token))
                {
                    lock (receivedByStream)
                    {
                        receivedByStream[serverStream.Id] = frame.Payload.Span[0];
                    }
                    break;
                }
            }, readCts.Token));
            if (consumers.Count == 2) break;
        }

        try
        {
            await Task.WhenAll(consumers).WaitAsync(TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        }
        catch (OperationCanceledException) { }

        receivedByStream.Values.ShouldContain((byte)1);
        receivedByStream.Values.ShouldContain((byte)2);
    }

    [Fact]
    public async Task DisposeAsync_SendsGoodbye_PeerObservesClose()
    {
        IPEndPoint endpoint = GetEphemeralEndpoint();
        var (server, client, _, _) = NewPair();

        await using IListener listener = await server.ListenAsync(endpoint, TestContext.Current.CancellationToken);

        Task<IConnection> serverConnectTask = Task.Run(async () =>
        {
            await foreach (IConnection connection in listener.AcceptAsync(TestContext.Current.CancellationToken))
            {
                return connection;
            }
            throw new InvalidOperationException();
        });

        IConnection clientConnection = await client.ConnectAsync(endpoint, TestContext.Current.CancellationToken);
        IConnection serverConnection =
            await serverConnectTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        await clientConnection.DisposeAsync();

        // Server's AcceptStreamsAsync iterator should eventually terminate.
        using CancellationTokenSource readCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        readCts.CancelAfter(TimeSpan.FromSeconds(3));
        await foreach (IStream _ in serverConnection.AcceptStreamsAsync(readCts.Token))
        {
            // Drain — should immediately see no streams.
        }

        await serverConnection.DisposeAsync();
    }

    [Fact]
    public async Task LargePayload_RoundTrips()
    {
        IPEndPoint endpoint = GetEphemeralEndpoint();
        var (server, client, _, _) = NewPair();

        await using IListener listener = await server.ListenAsync(endpoint, TestContext.Current.CancellationToken);

        Task<IConnection> serverConnectTask = Task.Run(async () =>
        {
            await foreach (IConnection connection in listener.AcceptAsync(TestContext.Current.CancellationToken))
            {
                return connection;
            }
            throw new InvalidOperationException();
        });

        await using IConnection clientConnection = await client.ConnectAsync(endpoint, TestContext.Current.CancellationToken);
        await using IConnection serverConnection =
            await serverConnectTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        byte[] payload = new byte[256 * 1024];
        Random.Shared.NextBytes(payload);

        await using IStream clientStream = await clientConnection.OpenStreamAsync(TestContext.Current.CancellationToken);
        await clientStream.SendAsync(payload, FrameKind.Data, TestContext.Current.CancellationToken);

        IStream? serverStream = null;
        await foreach (IStream stream in serverConnection.AcceptStreamsAsync(TestContext.Current.CancellationToken))
        {
            serverStream = stream;
            break;
        }
        serverStream.ShouldNotBeNull();

        Frame? receivedFrame = null;
        using CancellationTokenSource readCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        readCts.CancelAfter(TimeSpan.FromSeconds(5));
        try
        {
            await foreach (Frame frame in serverStream.ReceiveAsync(readCts.Token))
            {
                receivedFrame = frame;
                break;
            }
        }
        catch (OperationCanceledException) { }

        receivedFrame.ShouldNotBeNull();
        receivedFrame.Value.Payload.ToArray().ShouldBe(payload);
        await serverStream.DisposeAsync();
    }

    [Fact]
    public async Task StreamIdAllocation_InitiatorAndAcceptorDontCollide()
    {
        IPEndPoint endpoint = GetEphemeralEndpoint();
        var (server, client, _, _) = NewPair();

        await using IListener listener = await server.ListenAsync(endpoint, TestContext.Current.CancellationToken);

        Task<IConnection> serverConnectTask = Task.Run(async () =>
        {
            await foreach (IConnection connection in listener.AcceptAsync(TestContext.Current.CancellationToken))
            {
                return connection;
            }
            throw new InvalidOperationException();
        });

        await using IConnection clientConnection = await client.ConnectAsync(endpoint, TestContext.Current.CancellationToken);
        await using IConnection serverConnection =
            await serverConnectTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        await using IStream clientStream = await clientConnection.OpenStreamAsync(TestContext.Current.CancellationToken);
        await using IStream serverStream = await serverConnection.OpenStreamAsync(TestContext.Current.CancellationToken);

        (clientStream.Id % 2).ShouldBe(1u);
        (serverStream.Id % 2).ShouldBe(0u);
    }
}
