# Rymote.Synapse.Cluster.Gossip

UDP gossip-lite `IMembershipProvider` for `Rymote.Synapse.Cluster`. Each node broadcasts periodic heartbeats over UDP to all known peers and tracks **Alive / Suspect / Dead** health transitions.

## What it does

- Binds a single UDP socket to `GossipPort` (default **7946**).
- Every `HeartbeatIntervalSeconds` (default **1 s**) broadcasts a `HeartbeatMessage` (MessagePack-encoded) to every known peer endpoint.
- Each heartbeat carries the sender's identity, endpoint, current subscription set, and its own view of the cluster — recipients learn about peers they did not already know (gossip fan-out).
- Tracks `last_seen[peer]` timestamps and fires `MembershipChange` events when a peer crosses a threshold:
  - **Alive → Suspect** after `SuspectAfterSeconds` (default **5 s**) without a heartbeat.
  - **Suspect → Dead** after `DeadAfterSeconds` (default **15 s**) without a heartbeat; the peer is removed from `Members`.
- Subscription propagation is piggybacked on heartbeats — calling `PublishSubscriptionAsync` / `WithdrawSubscriptionAsync` mutates the local set; the next heartbeat carries the updated set to all peers.
- Self-identity resolves via `SYNAPSE_NODE_ID` env var → `HOSTNAME` env var → file-persisted random GUID under `DataDirectory`.

## What it does NOT do

This is a simplified gossip implementation, **not** full SWIM. The following are explicitly out of scope:

- Indirect probes / ping-req (no third-party reachability verification).
- Incarnation numbers / refutation (a falsely-declared dead node cannot clear itself).
- Suspicion subjectivity / weighted voting.
- Multicast — heartbeats are N unicast UDP datagrams, one per known peer.

## Quickstart

```csharp
builder.UseCluster()
       .UseGossipMembership(opts =>
       {
           opts.SelfEndPoint = new IPEndPoint(IPAddress.Parse("10.0.0.1"), 7946);
           opts.Peers =
           [
               new GossipSeed(new NodeIdentity(Guid.Parse("...")), new IPEndPoint(IPAddress.Parse("10.0.0.2"), 7946)),
               new GossipSeed(new NodeIdentity(Guid.Parse("...")), new IPEndPoint(IPAddress.Parse("10.0.0.3"), 7946)),
           ];
       });
```

## Options

| Property | Default | Description |
|---|---|---|
| `SelfIdentity` | auto-resolved | Override self node identity. |
| `SelfEndPoint` | **required** | IP:port advertised to peers. |
| `GossipPort` | `7946` | UDP port to bind and send on. |
| `DataDirectory` | `./gossip-state` | Directory used for persisting generated node ID. |
| `Peers` | `[]` | Seed list of `GossipSeed` objects. |
| `HeartbeatIntervalSeconds` | `1` | How often to broadcast heartbeats. |
| `SuspectAfterSeconds` | `5` | Silence before peer becomes Suspect. |
| `DeadAfterSeconds` | `15` | Silence before peer is declared Dead and removed. |
