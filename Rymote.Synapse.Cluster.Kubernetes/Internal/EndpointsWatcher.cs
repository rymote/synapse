using System.Collections.Immutable;
using System.Net;
using k8s;
using k8s.Models;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;

namespace Rymote.Synapse.Cluster.Kubernetes.Internal;

internal sealed partial class EndpointsWatcher : IAsyncDisposable
{
    private readonly IKubernetes _kubernetesClient;
    private readonly KubernetesMembershipOptions _options;
    private readonly IPEndPoint _selfEndPoint;
    private readonly MembershipChangeSubject _changeSubject;
    private readonly ILogger _logger;
    private readonly CancellationTokenSource _stopTokenSource = new();
    private volatile EndpointSnapshot _currentSnapshot = EndpointSnapshot.Empty;
    private readonly Task _watchLoopTask;
    private bool _isDisposed;

    public EndpointsWatcher(
        IKubernetes kubernetesClient,
        KubernetesMembershipOptions options,
        IPEndPoint selfEndPoint,
        MembershipChangeSubject changeSubject,
        ILogger logger)
    {
        ArgumentNullException.ThrowIfNull(kubernetesClient);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(selfEndPoint);
        ArgumentNullException.ThrowIfNull(changeSubject);
        ArgumentNullException.ThrowIfNull(logger);

        _kubernetesClient = kubernetesClient;
        _options = options;
        _selfEndPoint = selfEndPoint;
        _changeSubject = changeSubject;
        _logger = logger;

#pragma warning disable CA2016 // cancellation token intentionally passed through _stopTokenSource internally
        _watchLoopTask = Task.Run(RunWatchLoopAsync);
#pragma warning restore CA2016
    }

    public EndpointSnapshot CurrentSnapshot => _currentSnapshot;

    private async Task RunWatchLoopAsync()
    {
        CancellationToken stopToken = _stopTokenSource.Token;
        int reconnectAttempt = 0;
        TimeSpan delay = _options.ReconnectInitialDelay;

        while (!stopToken.IsCancellationRequested && reconnectAttempt < _options.MaxReconnectAttempts)
        {
            try
            {
                await RunSingleWatchSessionAsync(stopToken).ConfigureAwait(false);
                reconnectAttempt = 0;
                delay = _options.ReconnectInitialDelay;
            }
            catch (OperationCanceledException) when (stopToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception watchException)
            {
                reconnectAttempt++;
                LogWatchSessionFailed(_logger, watchException, reconnectAttempt, _options.MaxReconnectAttempts);

                if (reconnectAttempt >= _options.MaxReconnectAttempts)
                {
                    LogMaxReconnectAttemptsReached(_logger, _options.MaxReconnectAttempts);
                    return;
                }

                TimeSpan jitter = TimeSpan.FromMilliseconds(Random.Shared.NextDouble() * 1000);
                TimeSpan actualDelay = delay + jitter;
                LogReconnecting(_logger, actualDelay, reconnectAttempt);

                await Task.Delay(actualDelay, stopToken).ConfigureAwait(false);
                delay = TimeSpan.FromTicks(Math.Min(delay.Ticks * 2, _options.ReconnectMaxDelay.Ticks));
            }
        }
    }

    private async Task RunSingleWatchSessionAsync(CancellationToken cancellationToken)
    {
        EndpointSnapshot initialSnapshot = await FetchInitialSnapshotAsync(cancellationToken).ConfigureAwait(false);
        PublishSnapshotDiff(initialSnapshot);

        Task<k8s.Autorest.HttpOperationResponse<V1EndpointsList>> watchResponseTask =
            _kubernetesClient.CoreV1.ListNamespacedEndpointsWithHttpMessagesAsync(
                namespaceParameter: _options.Namespace,
                fieldSelector: $"metadata.name={_options.ServiceName}",
                watch: true,
                cancellationToken: cancellationToken);

        Exception? watchError = null;

        await foreach ((WatchEventType eventType, V1Endpoints endpoints) in watchResponseTask
            .WatchAsync<V1Endpoints, V1EndpointsList>(
                onError: exception => watchError = exception,
                cancellationToken: cancellationToken)
            .ConfigureAwait(false))
        {
            if (watchError is not null)
            {
                throw watchError;
            }

            if (eventType == WatchEventType.Modified || eventType == WatchEventType.Added)
            {
                EndpointSnapshot newSnapshot = BuildSnapshot(endpoints);
                PublishSnapshotDiff(newSnapshot);
            }
            else if (eventType == WatchEventType.Deleted)
            {
                PublishSnapshotDiff(EndpointSnapshot.Empty);
            }
        }

        if (watchError is not null)
        {
            throw watchError;
        }
    }

    private async Task<EndpointSnapshot> FetchInitialSnapshotAsync(CancellationToken cancellationToken)
    {
        V1EndpointsList endpointsList = await _kubernetesClient.CoreV1
            .ListNamespacedEndpointsAsync(
                namespaceParameter: _options.Namespace,
                fieldSelector: $"metadata.name={_options.ServiceName}",
                cancellationToken: cancellationToken)
            .ConfigureAwait(false);

        V1Endpoints? serviceEndpoints = endpointsList.Items
            .FirstOrDefault(endpoints => endpoints.Metadata?.Name == _options.ServiceName);

        if (serviceEndpoints is null)
        {
            return EndpointSnapshot.Empty;
        }

        return BuildSnapshot(serviceEndpoints);
    }

    private EndpointSnapshot BuildSnapshot(V1Endpoints endpoints)
    {
        ImmutableList<EndpointEntry>.Builder builder = ImmutableList.CreateBuilder<EndpointEntry>();

        if (endpoints.Subsets is null)
        {
            return EndpointSnapshot.Empty;
        }

        foreach (V1EndpointSubset subset in endpoints.Subsets)
        {
            if (subset.Addresses is null)
            {
                continue;
            }

            foreach (V1EndpointAddress address in subset.Addresses)
            {
                if (!IPAddress.TryParse(address.Ip, out IPAddress? parsedAddress))
                {
                    LogSkippingInvalidAddress(_logger, address.Ip);
                    continue;
                }

                if (parsedAddress.Equals(_selfEndPoint.Address))
                {
                    continue;
                }

                Guid deterministicId = PodIdentityResolver.ComputeVersion5Guid(
                    PodIdentityResolver.KubernetesNamespaceGuid,
                    address.Ip);

                NodeIdentity peerIdentity = new(deterministicId);
                IPEndPoint peerEndPoint = new(parsedAddress, _options.Port);

                builder.Add(new EndpointEntry(peerIdentity, peerEndPoint));
            }
        }

        return new EndpointSnapshot(builder.ToImmutable());
    }

    private void PublishSnapshotDiff(EndpointSnapshot newSnapshot)
    {
        EndpointSnapshot previousSnapshot = _currentSnapshot;
        _currentSnapshot = newSnapshot;

        IReadOnlyList<MembershipChange> changes = newSnapshot.Diff(previousSnapshot);
        foreach (MembershipChange change in changes)
        {
            _changeSubject.Publish(change);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_isDisposed)
        {
            return;
        }

        _isDisposed = true;

        await _stopTokenSource.CancelAsync().ConfigureAwait(false);

        try
        {
            await _watchLoopTask.ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            _stopTokenSource.Dispose();
        }
    }

    [LoggerMessage(EventId = 9101, Level = LogLevel.Warning,
        Message = "Kubernetes watch session failed (attempt {Attempt}/{MaxAttempts}).")]
    private static partial void LogWatchSessionFailed(ILogger logger, Exception exception, int attempt, int maxAttempts);

    [LoggerMessage(EventId = 9102, Level = LogLevel.Error,
        Message = "Maximum reconnect attempts ({MaxAttempts}) reached. Kubernetes watch loop stopped.")]
    private static partial void LogMaxReconnectAttemptsReached(ILogger logger, int maxAttempts);

    [LoggerMessage(EventId = 9103, Level = LogLevel.Debug,
        Message = "Reconnecting Kubernetes watch in {Delay} (attempt {Attempt}).")]
    private static partial void LogReconnecting(ILogger logger, TimeSpan delay, int attempt);

    [LoggerMessage(EventId = 9104, Level = LogLevel.Warning,
        Message = "Skipping endpoint address with invalid IP: '{IpAddress}'.")]
    private static partial void LogSkippingInvalidAddress(ILogger logger, string ipAddress);
}
