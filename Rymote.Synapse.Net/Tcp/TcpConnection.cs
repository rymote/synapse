namespace Rymote.Synapse.Net.Tcp;

using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net.Security;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;
using Rymote.Synapse.Net.Configuration;
using Rymote.Synapse.Net.Framing;
using Rymote.Synapse.Net.Heartbeat;
using Rymote.Synapse.Networking;

internal sealed partial class TcpConnection : IConnection
{
    private readonly SslStream _stream;
    private readonly TcpTransportOptions _options;
    private readonly ILogger _logger;
    private readonly SemaphoreSlim _writerLock = new(1, 1);
    private readonly ConcurrentDictionary<uint, TcpStream> _streams = new();
    private readonly Channel<IStream> _acceptedStreams = Channel.CreateUnbounded<IStream>();
    private readonly CancellationTokenSource _connectionLifetime = new();
    private readonly TaskCompletionSource _closedSource = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Task _readerTask;
    private readonly HeartbeatLoop _heartbeat;
    private readonly bool _isInitiator;
    private long _nextStreamIdRaw;
    private readonly int _negotiatedMaxFrameSize;
    private int _disposed;

    public TcpConnection(
        SslStream stream,
        TcpTransportOptions options,
        NodeIdentity remoteIdentity,
        int negotiatedMaxFrameSize,
        bool isInitiator,
        ILogger logger)
    {
        _stream = stream ?? throw new ArgumentNullException(nameof(stream));
        _options = options ?? throw new ArgumentNullException(nameof(options));
        RemoteIdentity = remoteIdentity;
        _negotiatedMaxFrameSize = negotiatedMaxFrameSize;
        _isInitiator = isInitiator;
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        // Initiator allocates 1, 3, 5... ; acceptor allocates 2, 4, 6...
        _nextStreamIdRaw = isInitiator ? -1L : 0L; // first Interlocked.Add(+2) -> 1 (initiator) or 2 (acceptor)

        _heartbeat = new HeartbeatLoop(
            sendControlFrame: (payload, kind, cancellationToken) =>
                new ValueTask(WriteFrameAsync(kind, 0u, payload, cancellationToken)),
            onTimeout: async (reason, cancellationToken) =>
            {
                await TrySendGoodbyeAsync(reason, cancellationToken);
                await DisposeInternalAsync();
            },
            keepAliveInterval: options.KeepAliveInterval,
            maxMissedHeartbeats: options.MaxMissedHeartbeats,
            logger: logger);

        _readerTask = Task.Run(ReadLoopAsync);
    }

    public NodeIdentity RemoteIdentity { get; }

    public Task<IStream> OpenStreamAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);

        uint newId = AllocateStreamId();
        TcpStream tcpStream = new(this, newId, _options.MaxStreamReceiveBuffer);
        if (!_streams.TryAdd(newId, tcpStream))
        {
            throw new InvalidOperationException($"Stream {newId} already exists.");
        }
        return Task.FromResult<IStream>(tcpStream);
    }

    public IAsyncEnumerable<IStream> AcceptStreamsAsync(CancellationToken cancellationToken) =>
        _acceptedStreams.Reader.ReadAllAsync(cancellationToken);

    public Task WaitForClosedAsync(CancellationToken cancellationToken) =>
        _closedSource.Task.WaitAsync(cancellationToken);

    public async ValueTask DisposeAsync()
    {
        await TrySendGoodbyeAsync("shutdown", CancellationToken.None);
        await DisposeInternalAsync();
    }

    internal async Task WriteFrameAsync(FrameKind kind, uint streamId, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);

        await _writerLock.WaitAsync(cancellationToken);
        try
        {
            ArrayBufferWriter<byte> writer = new();
            FrameCodec.WriteFrame(writer, new Frame(kind, streamId, payload));
            await _stream.WriteAsync(writer.WrittenMemory, cancellationToken);
            await _stream.FlushAsync(cancellationToken);
        }
        finally
        {
            _writerLock.Release();
        }
    }

    internal void OnStreamDisposed(uint id) => _streams.TryRemove(id, out _);

    private async Task ReadLoopAsync()
    {
        PipeReader reader = PipeReader.Create(_stream, new StreamPipeReaderOptions(
            bufferSize: 64 * 1024,
            minimumReadSize: 4,
            leaveOpen: true));

        try
        {
            while (!_connectionLifetime.IsCancellationRequested)
            {
                ReadResult readResult = await reader.ReadAsync(_connectionLifetime.Token);
                ReadOnlySequence<byte> buffer = readResult.Buffer;

                while (FrameCodec.TryReadFrame(buffer, _negotiatedMaxFrameSize, out Frame frame, out SequencePosition consumed))
                {
                    buffer = buffer.Slice(consumed);
                    HandleFrame(frame);
                }

                reader.AdvanceTo(buffer.Start, buffer.End);

                if (readResult.IsCompleted)
                {
                    break;
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (InvalidDataException protocolError)
        {
            LogProtocolError(_logger, protocolError);
            await TrySendGoodbyeAsync("frame_too_large", CancellationToken.None);
        }
        catch (Exception unexpected)
        {
            LogReaderEnded(_logger, unexpected);
        }
        finally
        {
            await reader.CompleteAsync();
            await DisposeInternalAsync();
        }
    }

    private void HandleFrame(Frame frame)
    {
        switch (frame.Kind)
        {
            case FrameKind.Ping:
                _ = WriteFrameAsync(FrameKind.Pong, 0u, ReadOnlyMemory<byte>.Empty, _connectionLifetime.Token);
                return;
            case FrameKind.Pong:
                _heartbeat.OnPongReceived();
                return;
            case FrameKind.Goodbye:
                string reason = System.Text.Encoding.UTF8.GetString(frame.Payload.Span);
                LogPeerGoodbye(_logger, reason);
                _ = DisposeInternalAsync().AsTask();
                return;
            case FrameKind.Control when frame.StreamId == 0u:
                return;
        }

        if (frame.StreamId == 0u)
        {
            return;
        }

        TcpStream tcpStream = _streams.GetOrAdd(frame.StreamId, id =>
        {
            TcpStream created = new(this, id, _options.MaxStreamReceiveBuffer);
            _acceptedStreams.Writer.TryWrite(created);
            return created;
        });

        if (!tcpStream.TryEnqueueInbound(frame))
        {
            LogStreamBufferOverflow(_logger, frame.StreamId);
            _ = TrySendGoodbyeAsync("stream_buffer_overflow", CancellationToken.None).AsTask();
            _ = DisposeInternalAsync().AsTask();
        }
    }

    private async ValueTask TrySendGoodbyeAsync(string reason, CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref _disposed) == 1)
        {
            return;
        }

        try
        {
            byte[] reasonBytes = System.Text.Encoding.UTF8.GetBytes(reason);
            await WriteFrameAsync(FrameKind.Goodbye, 0u, reasonBytes, cancellationToken);
        }
        catch
        {
            // Best-effort.
        }
    }

    private async ValueTask DisposeInternalAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        await _connectionLifetime.CancelAsync();
        await _heartbeat.DisposeAsync();

        foreach (TcpStream tcpStream in _streams.Values)
        {
            tcpStream.CompleteInbound();
        }
        _streams.Clear();
        _acceptedStreams.Writer.TryComplete();
        _closedSource.TrySetResult();

        try { await _stream.DisposeAsync(); } catch { }
        _writerLock.Dispose();
        _connectionLifetime.Dispose();
    }

    private uint AllocateStreamId()
    {
        // Returns 1, 3, 5, ... for initiator; 2, 4, 6, ... for acceptor.
        long incremented = Interlocked.Add(ref _nextStreamIdRaw, 2);
        return (uint)incremented;
    }

    [LoggerMessage(EventId = 7001, Level = LogLevel.Warning,
        Message = "TCP frame decode error; closing connection.")]
    private static partial void LogProtocolError(ILogger logger, Exception exception);

    [LoggerMessage(EventId = 7002, Level = LogLevel.Debug,
        Message = "TCP reader loop ended.")]
    private static partial void LogReaderEnded(ILogger logger, Exception exception);

    [LoggerMessage(EventId = 7003, Level = LogLevel.Information,
        Message = "Peer sent Goodbye: {Reason}")]
    private static partial void LogPeerGoodbye(ILogger logger, string reason);

    [LoggerMessage(EventId = 7004, Level = LogLevel.Warning,
        Message = "Stream {StreamId} buffer overflow; closing connection.")]
    private static partial void LogStreamBufferOverflow(ILogger logger, uint streamId);
}
