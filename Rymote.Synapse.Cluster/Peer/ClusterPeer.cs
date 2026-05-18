using System.Net;
using Microsoft.Extensions.Logging;
using Rymote.Synapse.BackoffPolicies;
using Rymote.Synapse.Networking;

namespace Rymote.Synapse.Cluster.Peer;

internal sealed partial class ClusterPeer : IAsyncDisposable
{
    private readonly ITransport _transport;
    private readonly ClusterOptions _options;
    private readonly ILogger<ClusterPeer> _logger;
    private readonly CancellationTokenSource _lifetime = new();
    private readonly ExponentialJitterBackoffPolicy _backoff;
    private IConnection? _connection;
    private Task? _runLoop;
    private int _disposed;
    private int _stateValue;

    public ClusterPeer(
        NodeIdentity remoteIdentity,
        EndPoint endPoint,
        bool isInitiator,
        ITransport transport,
        ClusterOptions options,
        ILogger<ClusterPeer> logger)
    {
        RemoteIdentity = remoteIdentity;
        EndPoint = endPoint;
        IsInitiator = isInitiator;
        _transport = transport ?? throw new ArgumentNullException(nameof(transport));
        _options = options ?? throw new ArgumentNullException(nameof(options));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _backoff = new ExponentialJitterBackoffPolicy(
            options.InitialReconnectDelay,
            options.MaxReconnectDelay,
            factor: 2.0,
            jitterRatio: 0.2);
        SetState(ClusterPeerState.Initial);
    }

    public NodeIdentity RemoteIdentity { get; }
    public EndPoint EndPoint { get; }
    public bool IsInitiator { get; }
    public ClusterPeerState State => (ClusterPeerState)Volatile.Read(ref _stateValue);
    public IConnection? Connection => _connection;
    public bool IsDead => State == ClusterPeerState.Dead;

    public Task StartAsync(CancellationToken cancellationToken)
    {
        if (!IsInitiator)
        {
            SetState(ClusterPeerState.Disconnected);
            return Task.CompletedTask;
        }

        _runLoop = Task.Run(() => InitiatorLoopAsync(_lifetime.Token), _lifetime.Token);
        return Task.CompletedTask;
    }

    public void OnInboundConnection(IConnection inbound)
    {
        if (IsInitiator)
        {
            LogIgnoringInboundConnection(_logger, RemoteIdentity);
#pragma warning disable CA2012
            _ = inbound.DisposeAsync();
#pragma warning restore CA2012
            return;
        }

        IConnection? previousConnection = Interlocked.Exchange(ref _connection, inbound);
        if (previousConnection is not null)
        {
            ConnectionLost?.Invoke(this, EventArgs.Empty);
#pragma warning disable CA2012
            _ = previousConnection.DisposeAsync();
#pragma warning restore CA2012
        }

        SetState(ClusterPeerState.Connected);
        ConnectionReady?.Invoke(this, inbound);
    }

    public event EventHandler<IConnection>? ConnectionReady;
    public event EventHandler? ConnectionLost;
    public event EventHandler? PeerDead;

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        await _lifetime.CancelAsync();
        if (_runLoop is not null)
        {
            try { await _runLoop; } catch (OperationCanceledException) { }
        }
        if (_connection is not null)
        {
#pragma warning disable CA1031
            try { await _connection.DisposeAsync(); } catch { }
#pragma warning restore CA1031
        }
        _lifetime.Dispose();
    }

    private async Task InitiatorLoopAsync(CancellationToken cancellationToken)
    {
        DateTimeOffset deadPeerDeadline = DateTimeOffset.UtcNow + _options.DeadPeerTimeout;
        int attempt = 0;

        while (!cancellationToken.IsCancellationRequested)
        {
            attempt++;
            SetState(attempt == 1 ? ClusterPeerState.Connecting : ClusterPeerState.Reconnecting);

            try
            {
                using CancellationTokenSource connectCts =
                    CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                connectCts.CancelAfter(_options.ConnectTimeout);

                IConnection connection = await _transport.ConnectAsync(EndPoint, connectCts.Token);
                _connection = connection;
                SetState(ClusterPeerState.Connected);
                ConnectionReady?.Invoke(this, connection);

                await WaitForConnectionToCloseAsync(connection, cancellationToken);

                _connection = null;
                ConnectionLost?.Invoke(this, EventArgs.Empty);
                SetState(ClusterPeerState.Disconnected);
                attempt = 0;
                deadPeerDeadline = DateTimeOffset.UtcNow + _options.DeadPeerTimeout;
                continue;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { break; }
#pragma warning disable CA1031
            catch (Exception attemptError)
            {
                LogConnectAttemptFailed(_logger, attemptError, RemoteIdentity, attempt);
            }
#pragma warning restore CA1031

            if (attempt >= _options.MaxReconnectAttempts || DateTimeOffset.UtcNow >= deadPeerDeadline)
            {
                SetState(ClusterPeerState.Dead);
                LogPeerDeclaredDead(_logger, RemoteIdentity, attempt);
                PeerDead?.Invoke(this, EventArgs.Empty);
                return;
            }

            try
            {
                TimeSpan delay = _backoff.GetDelay(attempt);
                await Task.Delay(delay, cancellationToken);
            }
            catch (OperationCanceledException) { break; }
        }
    }

    private static async Task WaitForConnectionToCloseAsync(IConnection connection, CancellationToken cancellationToken)
    {
        try
        {
            await connection.WaitForClosedAsync(cancellationToken);
        }
        catch (OperationCanceledException) { }
#pragma warning disable CA1031
        catch (Exception) { }
#pragma warning restore CA1031
    }

    private void SetState(ClusterPeerState newState) =>
        Volatile.Write(ref _stateValue, (int)newState);

    [LoggerMessage(EventId = 8001, Level = LogLevel.Debug,
        Message = "Ignoring inbound connection from peer {RemoteIdentity}; this side is the initiator.")]
    private static partial void LogIgnoringInboundConnection(ILogger logger, NodeIdentity remoteIdentity);

    [LoggerMessage(EventId = 8002, Level = LogLevel.Debug,
        Message = "Connect attempt {Attempt} to peer {RemoteIdentity} failed.")]
    private static partial void LogConnectAttemptFailed(ILogger logger, Exception exception, NodeIdentity remoteIdentity, int attempt);

    [LoggerMessage(EventId = 8003, Level = LogLevel.Warning,
        Message = "Peer {RemoteIdentity} declared dead after {Attempts} reconnect attempts.")]
    private static partial void LogPeerDeclaredDead(ILogger logger, NodeIdentity remoteIdentity, int attempts);
}
