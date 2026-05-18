using System.Net;
using k8s;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;
using PublicIMembershipProvider = Rymote.Synapse.Cluster.IMembershipProvider;
using PublicINodeDescriptor = Rymote.Synapse.Cluster.INodeDescriptor;
using PublicMembershipChange = Rymote.Synapse.Cluster.MembershipChange;

namespace Rymote.Synapse.Cluster.Kubernetes.Internal;

internal sealed partial class KubernetesMembershipProvider : PublicIMembershipProvider, IAsyncDisposable
{
    private readonly KubernetesMembershipOptions _options;
    private readonly ILogger<KubernetesMembershipProvider> _logger;
    private readonly MembershipChangeSubject _changeSubject;
    private readonly EndpointsWatcher _endpointsWatcher;
    private readonly IKubernetes _kubernetesClient;
    private readonly NodeIdentity _selfIdentity;
    private readonly IPEndPoint _selfEndPoint;
    private bool _isDisposed;

    public KubernetesMembershipProvider(
        KubernetesMembershipOptions options,
        ILogger<KubernetesMembershipProvider> logger)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        _options = options;
        _logger = logger;
        _selfIdentity = PodIdentityResolver.ResolveIdentity();
        _selfEndPoint = PodIdentityResolver.ResolveSelfEndPoint(options.Port);

        _changeSubject = new MembershipChangeSubject();
        _kubernetesClient = KubernetesClientFactory.Create(options);
        _endpointsWatcher = new EndpointsWatcher(
            _kubernetesClient,
            options,
            _selfEndPoint,
            _changeSubject,
            logger);

        LogProviderInitialized(_logger, _selfIdentity);
    }

    public NodeIdentity Self => _selfIdentity;

    public IReadOnlyCollection<PublicINodeDescriptor> Members =>
        _endpointsWatcher.CurrentSnapshot.ToNodeDescriptors();

    public IObservable<PublicMembershipChange> Changes => _changeSubject;

    public EndPoint? SelfEndPoint => _selfEndPoint;

    public Task PublishSubscriptionAsync(string typeName, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_isDisposed, this);
        LogPublishSubscriptionNoOp(_logger, typeName);
        return Task.CompletedTask;
    }

    public Task WithdrawSubscriptionAsync(string typeName, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_isDisposed, this);
        LogWithdrawSubscriptionNoOp(_logger, typeName);
        return Task.CompletedTask;
    }

    public async ValueTask DisposeAsync()
    {
        if (_isDisposed)
        {
            return;
        }

        _isDisposed = true;

        await _endpointsWatcher.DisposeAsync().ConfigureAwait(false);
        _kubernetesClient.Dispose();
    }

    [LoggerMessage(EventId = 9100, Level = LogLevel.Information,
        Message = "Kubernetes membership provider initialized for node {NodeIdentity}.")]
    private static partial void LogProviderInitialized(ILogger logger, NodeIdentity nodeIdentity);

    [LoggerMessage(EventId = 9105, Level = LogLevel.Debug,
        Message = "PublishSubscriptionAsync called for type '{TypeName}' — no-op in Kubernetes provider.")]
    private static partial void LogPublishSubscriptionNoOp(ILogger logger, string typeName);

    [LoggerMessage(EventId = 9106, Level = LogLevel.Debug,
        Message = "WithdrawSubscriptionAsync called for type '{TypeName}' — no-op in Kubernetes provider.")]
    private static partial void LogWithdrawSubscriptionNoOp(ILogger logger, string typeName);
}
