namespace Rymote.Synapse.Tests.Networking.Quic;

#pragma warning disable CA1416

using System.Net;
using System.Net.Quic;
using System.Net.Sockets;
using global::Rymote.Synapse.Net.Configuration;
using global::Rymote.Synapse.Net.Quic;
using global::Rymote.Synapse.Networking;
using Microsoft.Extensions.Logging.Abstractions;
using Shouldly;
using Xunit;

[Trait("Quic", "Required")]
public class QuicTransportTests
{
    private static bool QuicAvailable => QuicListener.IsSupported && QuicConnection.IsSupported;

    private static IPEndPoint GetEphemeralEndpoint()
    {
        Socket probe = new(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        probe.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        int port = ((IPEndPoint)probe.LocalEndPoint!).Port;
        probe.Dispose();
        return new IPEndPoint(IPAddress.Loopback, port);
    }

    private static (QuicTransport server, QuicTransport client, NodeIdentity serverId, NodeIdentity clientId) NewPair()
    {
        var serverCert = TestCertificates.GenerateEphemeral("CN=quic-server");
        var clientCert = TestCertificates.GenerateEphemeral("CN=quic-client");
        bool AlwaysValid(object sender, System.Security.Cryptography.X509Certificates.X509Certificate? certificate,
            System.Security.Cryptography.X509Certificates.X509Chain? chain,
            System.Net.Security.SslPolicyErrors errors) => true;

#pragma warning disable CA5359 // Accept any certificate in test — ephemeral self-signed certs cannot satisfy chain validation
        QuicTransportOptions serverOptions = new()
        {
            ServerCertificate = serverCert,
            ClientCertificate = clientCert,
            CertificateValidationCallback = AlwaysValid,
            HandshakeTimeout = TimeSpan.FromSeconds(5)
        };
        QuicTransportOptions clientOptions = new()
        {
            ServerCertificate = serverCert,
            ClientCertificate = clientCert,
            CertificateValidationCallback = AlwaysValid,
            HandshakeTimeout = TimeSpan.FromSeconds(5)
        };
#pragma warning restore CA5359

        NodeIdentity serverIdentity = NodeIdentity.NewIdentity();
        NodeIdentity clientIdentity = NodeIdentity.NewIdentity();

        QuicTransport server = new(serverOptions, serverIdentity, NullLoggerFactory.Instance);
        QuicTransport client = new(clientOptions, clientIdentity, NullLoggerFactory.Instance);
        return (server, client, serverIdentity, clientIdentity);
    }

    [Fact]
    public async Task ListenAndConnect_HandshakeCompletes_RemoteIdentitySet()
    {
        Assert.SkipWhen(!QuicAvailable, "QUIC not supported on this platform.");

        IPEndPoint endpoint = GetEphemeralEndpoint();
        var (server, client, serverId, clientId) = NewPair();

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
            await serverConnectTask.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        clientConnection.RemoteIdentity.ShouldBe(serverId);
        serverConnection.RemoteIdentity.ShouldBe(clientId);
    }

    [Fact]
    public async Task OpenStream_SendReceive_RoundTrips()
    {
        Assert.SkipWhen(!QuicAvailable, "QUIC not supported on this platform.");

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
            await serverConnectTask.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        await using IStream clientStream = await clientConnection.OpenStreamAsync(TestContext.Current.CancellationToken);
        await clientStream.SendAsync(new byte[] { 1, 2, 3 }, FrameKind.Data, TestContext.Current.CancellationToken);

        IStream? serverStream = null;
        await foreach (IStream stream in serverConnection.AcceptStreamsAsync(TestContext.Current.CancellationToken))
        {
            serverStream = stream;
            break;
        }
        serverStream.ShouldNotBeNull();

        Frame? received = null;
        using CancellationTokenSource readCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        readCts.CancelAfter(TimeSpan.FromSeconds(3));
        try
        {
            await foreach (Frame frame in serverStream.ReceiveAsync(readCts.Token))
            {
                received = frame;
                break;
            }
        }
        catch (OperationCanceledException) { }

        received.ShouldNotBeNull();
        received.Value.Payload.ToArray().ShouldBe(new byte[] { 1, 2, 3 });
        await serverStream.DisposeAsync();
    }

    [Fact]
    public async Task DisposeAsync_PeerObservesClose()
    {
        Assert.SkipWhen(!QuicAvailable, "QUIC not supported on this platform.");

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
            await serverConnectTask.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        await clientConnection.DisposeAsync();

        using CancellationTokenSource readCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        readCts.CancelAfter(TimeSpan.FromSeconds(3));
        try
        {
            await foreach (IStream _ in serverConnection.AcceptStreamsAsync(readCts.Token)) { }
        }
        catch (OperationCanceledException) { }

        await serverConnection.DisposeAsync();
    }

    [Fact]
    public async Task LargePayload_RoundTrips()
    {
        Assert.SkipWhen(!QuicAvailable, "QUIC not supported on this platform.");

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
            await serverConnectTask.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        byte[] payload = new byte[64 * 1024];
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

        Frame? received = null;
        using CancellationTokenSource readCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        readCts.CancelAfter(TimeSpan.FromSeconds(5));
        try
        {
            await foreach (Frame frame in serverStream.ReceiveAsync(readCts.Token))
            {
                received = frame;
                break;
            }
        }
        catch (OperationCanceledException) { }

        received.ShouldNotBeNull();
        received.Value.Payload.ToArray().ShouldBe(payload);
        await serverStream.DisposeAsync();
    }

    [Fact]
    public async Task MultipleStreams_OperateIndependently()
    {
        Assert.SkipWhen(!QuicAvailable, "QUIC not supported on this platform.");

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
            await serverConnectTask.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        await using IStream streamA = await clientConnection.OpenStreamAsync(TestContext.Current.CancellationToken);
        await using IStream streamB = await clientConnection.OpenStreamAsync(TestContext.Current.CancellationToken);
        streamA.Id.ShouldNotBe(streamB.Id);
    }

    [Fact]
    public async Task PlatformNotSupported_ThrowsAtConstruction()
    {
        if (QuicAvailable)
        {
            Assert.SkipWhen(QuicAvailable, "QUIC IS supported here — this test only runs on unsupported platforms.");
        }
        QuicTransportOptions options = new()
        {
            ServerCertificate = TestCertificates.GenerateEphemeral(),
            ClientCertificate = TestCertificates.GenerateEphemeral()
        };

        Should.Throw<PlatformNotSupportedException>(() =>
            new QuicTransport(options, NodeIdentity.NewIdentity(), NullLoggerFactory.Instance));
    }
}

#pragma warning restore CA1416
