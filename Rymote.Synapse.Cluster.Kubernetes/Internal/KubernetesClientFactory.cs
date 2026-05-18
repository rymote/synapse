using k8s;

namespace Rymote.Synapse.Cluster.Kubernetes.Internal;

internal static class KubernetesClientFactory
{
    public static IKubernetes Create(KubernetesMembershipOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        KubernetesClientConfiguration configuration = options.UseLocalKubeconfig
            ? KubernetesClientConfiguration.BuildConfigFromConfigFile()
            : KubernetesClientConfiguration.InClusterConfig();

        return new k8s.Kubernetes(configuration);
    }
}
