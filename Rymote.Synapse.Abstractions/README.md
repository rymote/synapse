# Rymote.Synapse.Abstractions

Public contracts for [Rymote.Synapse](https://github.com/rymote/synapse) — interfaces, records, attributes, and enums shared by every Synapse package.

This package contains no implementations. Reference it directly only if you are building a Synapse extension (a transport, membership provider, serializer, or persistence backend). Applications should reference `Rymote.Synapse.Core` instead.

## What's in this package

- Event-bus contracts: `ISynapseBus`, `IEventHandler<TPayload>`, `IEventContext`, `Subscription`, `Envelope<TPayload>`, `EnvelopeHeader`, `PublishOptions`.
- Dispatch policy types: `DispatchPolicy.Synchronous`, `DispatchPolicy.FireAndForget`, `DispatchPolicy.AtLeastOnce`, `DispatchKind`, `DispatchHint`.
- Failure and backoff contracts: `IFailurePolicy`, `IBackoffPolicy`, `IRetryFailurePolicyBuilder`, `FailureContext`, `FailureDecision`, `DeadLetterDestination`.
- Serialization contracts: `ISerializer`, `IEnvelopeCodec`, `ITypeRegistry`.
- Attributes: `[SynapseMessage]`, `[DispatchPolicy]`, `[SynapseHandler]`.
- Transport contracts (used by `Rymote.Synapse.Net`): `ITransport`, `IListener`, `IConnection`, `Frame`, `FrameKind`.
- Membership contracts (used by `Rymote.Synapse.Cluster`): `IMembershipProvider`, `INodeDescriptor`, `MembershipChange`, `NodeHealth`, `MembershipChangeKind`.
- Persistence contracts (used by `Rymote.Synapse.Persistence.*`): `IMessageLog`, `LogPosition`, `LoggedEnvelope`.
