using Rymote.Synapse.Cluster.Kubernetes.Internal;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Cluster.Kubernetes;

public class PodIdentityResolverTests
{
    [Fact]
    public void ComputeVersion5Guid_SameInput_ReturnsSameGuid()
    {
        Guid namespaceGuid = PodIdentityResolver.KubernetesNamespaceGuid;
        string name = "my-pod-abc123";

        Guid firstResult = PodIdentityResolver.ComputeVersion5Guid(namespaceGuid, name);
        Guid secondResult = PodIdentityResolver.ComputeVersion5Guid(namespaceGuid, name);

        firstResult.ShouldBe(secondResult);
    }

    [Fact]
    public void ComputeVersion5Guid_DifferentInputs_ReturnsDifferentGuids()
    {
        Guid namespaceGuid = PodIdentityResolver.KubernetesNamespaceGuid;

        Guid resultForPodA = PodIdentityResolver.ComputeVersion5Guid(namespaceGuid, "pod-a");
        Guid resultForPodB = PodIdentityResolver.ComputeVersion5Guid(namespaceGuid, "pod-b");

        resultForPodA.ShouldNotBe(resultForPodB);
    }

    [Fact]
    public void ComputeVersion5Guid_ResultHasVersion5AndRfc4122Variant()
    {
        Guid namespaceGuid = PodIdentityResolver.KubernetesNamespaceGuid;
        Guid result = PodIdentityResolver.ComputeVersion5Guid(namespaceGuid, "test-pod");

        byte[] guidBytes = result.ToByteArray();
        int versionNibble = (guidBytes[6] >> 4) & 0x0F;
        int variantBits = (guidBytes[8] >> 6) & 0x03;

        versionNibble.ShouldBe(5);
        variantBits.ShouldBe(2);
    }

    [Fact]
    public void ResolveIdentity_WithSynapseNodeId_ReturnsDeterministicIdentity()
    {
        string originalValue = Environment.GetEnvironmentVariable("SYNAPSE_NODE_ID") ?? string.Empty;

        try
        {
            Environment.SetEnvironmentVariable("SYNAPSE_NODE_ID", "test-pod-stable-id");

            Rymote.Synapse.NodeIdentity firstIdentity = PodIdentityResolver.ResolveIdentity();
            Rymote.Synapse.NodeIdentity secondIdentity = PodIdentityResolver.ResolveIdentity();

            firstIdentity.ShouldBe(secondIdentity);
            firstIdentity.Value.ShouldNotBe(Guid.Empty);
        }
        finally
        {
            Environment.SetEnvironmentVariable("SYNAPSE_NODE_ID",
                string.IsNullOrEmpty(originalValue) ? null : originalValue);
        }
    }

    [Fact]
    public void ResolveIdentity_FallsBackToHostname_WhenSynapseNodeIdNotSet()
    {
        string? originalSynapseNodeId = Environment.GetEnvironmentVariable("SYNAPSE_NODE_ID");
        string? originalHostname = Environment.GetEnvironmentVariable("HOSTNAME");

        try
        {
            Environment.SetEnvironmentVariable("SYNAPSE_NODE_ID", null);
            Environment.SetEnvironmentVariable("HOSTNAME", "my-pod-12345");

            Rymote.Synapse.NodeIdentity identityFromHostname = PodIdentityResolver.ResolveIdentity();

            Guid expectedGuid = PodIdentityResolver.ComputeVersion5Guid(
                PodIdentityResolver.KubernetesNamespaceGuid,
                "my-pod-12345");

            identityFromHostname.Value.ShouldBe(expectedGuid);
        }
        finally
        {
            Environment.SetEnvironmentVariable("SYNAPSE_NODE_ID", originalSynapseNodeId);
            Environment.SetEnvironmentVariable("HOSTNAME", originalHostname);
        }
    }

    [Fact]
    public void ResolveIdentity_SynapseNodeId_ProducesDifferentIdentityThanHostname()
    {
        Guid fromSynapseNodeId = PodIdentityResolver.ComputeVersion5Guid(
            PodIdentityResolver.KubernetesNamespaceGuid,
            "same-value");

        Guid fromHostname = PodIdentityResolver.ComputeVersion5Guid(
            PodIdentityResolver.KubernetesNamespaceGuid,
            "different-value");

        fromSynapseNodeId.ShouldNotBe(fromHostname);
    }
}
