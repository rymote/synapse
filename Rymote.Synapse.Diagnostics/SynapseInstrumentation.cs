using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace Rymote.Synapse.Diagnostics;

public static class SynapseInstrumentation
{
    public static readonly ActivitySource ActivitySource = new(
        SynapseInstrumentationConstants.SourceName,
        SynapseInstrumentationConstants.SourceVersion);

    public static readonly Meter Meter = new(
        SynapseInstrumentationConstants.MeterName,
        SynapseInstrumentationConstants.SourceVersion);

    public static readonly Counter<long> PublishCount =
        Meter.CreateCounter<long>("synapse.bus.publish.count",
            description: "Number of messages published via ISynapseBus.");

    public static readonly Histogram<double> PublishDurationMilliseconds =
        Meter.CreateHistogram<double>("synapse.bus.publish.duration",
            unit: "ms",
            description: "Duration of ISynapseBus.PublishAsync including all local dispatch.");

    public static readonly Counter<long> HandlerCount =
        Meter.CreateCounter<long>("synapse.bus.handler.count",
            description: "Number of handler invocations, tagged by outcome.");

    public static readonly Histogram<double> HandlerDurationMilliseconds =
        Meter.CreateHistogram<double>("synapse.bus.handler.duration",
            unit: "ms",
            description: "Duration of individual handler invocations.");

    public static readonly Counter<long> ClusterSendCount =
        Meter.CreateCounter<long>("synapse.cluster.send.count",
            description: "Number of outbound cluster sends, tagged by peer_identity, type_name, outcome.");

    public static readonly Counter<long> DeadLetteredCount =
        Meter.CreateCounter<long>("synapse.atleastonce.dead_lettered.count",
            description: "Number of AtLeastOnce envelopes routed to DLR when their target peer died.");
}
