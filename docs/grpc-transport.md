# Control and data transports

Curvine uses typed gRPC for control traffic and ORPC for bulk data. Transfer
job submission, status and cancellation run over gRPC. The workers executing
those jobs use the ORPC block path for Curvine file data.

| Endpoint | Default | Transport |
| --- | ---: | --- |
| Master metadata, worker reports and embedded transfer coordination | 8995 | gRPC |
| Raft consensus, proposals and snapshot reports | 8996 | gRPC |
| Worker block I/O, including batch and replication data | 8997 | ORPC |
| Raft snapshot downloads | 8999 | ORPC |
| Worker commands and replication coordination | 9005 | gRPC |
| Standalone transfer coordination | 9010 | gRPC |

Master metadata requests and responses support up to 64 MiB, including
unpaginated `ListStatus` responses. Custom gRPC clients can use this range
by setting their message limits to 64 MiB. Worker, transfer and Raft
control messages use a 20 MiB limit.

The worker advertises its ORPC endpoint through the existing `rpc_port` and
its gRPC endpoint through `control_rpc_port`. For Raft, `journal.rpc_port`
serves gRPC and `journal.snapshot_rpc_port` serves ORPC. Peers on different
hosts can use the defaults. If multiple peers share a host, assign distinct
ports and set `snapshot_port` on each entry in `journal.journal_addrs`.

Use the rolling procedure below when old binaries are still present.
Open the control ports to their clients and the ORPC ports to the components
that transfer data. The stock worker control port is 9005 because the MDS
service already uses 8998.

Reads and writes use the upstream ORPC buffering settings. Remove
`read_pipeline_window` and `write_pipeline_window` from configurations
created for the earlier full gRPC prototype. Block stream lifecycle requests
use the same ORPC connection as their data.

## Master connection scheduling

Each master gRPC connection runs its HTTP/2 driver and stream tasks on one
dedicated I/O thread. The master shares these threads across connections
and starts up to `master.io_threads`, capped by the CPU parallelism available
to the process. Blocking metadata and heartbeat work still uses the existing
worker pools. The connection and global request limits apply as before.

The native client starts its transport threads on the first master gRPC
call. A client context uses up to the smaller of `client.io_threads` and
`client.master_conn_pool_size` threads, shared across master addresses.
Legacy-only clients start none. Allow for these additional threads when
setting process limits. Each pooled connection admits up to 512 active
master calls. Additional calls wait on that connection and the wait counts
toward the RPC deadline.

## Rolling upgrade and rollback

The wire protocol is selected explicitly. A gRPC client talking directly to an old ORPC endpoint fails its handshake. An old client needs an ORPC listener. During the rollout an upgraded server can serve both clients against the same metadata, session state and retry cache. A connection or authentication failure never switches a mutation to a different transport.

| Peer combination | Settings during the overlap |
| --- | --- |
| Old client or worker to upgraded master | Continue using the original master address. Enable the master's dual listeners. For secured clusters point old clients at their local tunnel. |
| Upgraded client or worker to old master | Set `client.grpc.use_legacy_orpc = true` and keep the original peer addresses. |
| Upgraded client to upgraded master | Set the same `dual_port_offset` on client and server. Leave `use_legacy_orpc` false to use gRPC. Both clients can use the same files concurrently. |
| Master or transfer scheduler to a mixture of workers | Use outbound ORPC until all workers have dual control listeners. The worker's old address carries block data and accepts legacy control only when explicitly enabled. |
| Mixed journal peers | Keep existing Raft IDs and advertised ports. Use outbound ORPC until all peers have dual listeners. Old peers request snapshots on their original journal ports. |

An example plaintext overlap uses a port offset of 100. This is a per-process configuration. Set the offset on each component that serves or dials the corresponding endpoints. Select outbound ORPC on masters, workers and coordinators during installation, and on any new client that still needs to reach old servers.

```toml
[master.grpc]
dual_port_offset = 100
[worker.grpc]
dual_port_offset = 100
[journal.grpc]
dual_port_offset = 100
use_legacy_orpc = true
[transfer.grpc]
dual_port_offset = 100
[client.grpc]
dual_port_offset = 100
use_legacy_orpc = true
```

For this profile the default master serves ORPC on 8995 and gRPC on 9095. The journal uses 8996 and 9096, with a separate ORPC snapshot listener on 8999. Standalone transfer uses 9010 and 9110. Worker gRPC always uses the advertised `worker.control_rpc_port` (default 9005). Its data port stays 8997. For colocated masters or journals assign distinct ports for every listener on that host, including the derived ports and each peer's `snapshot_port`. Firewall rules must cover both directions between journal peers, clients and masters, and schedulers and workers. Keep block and snapshot endpoints inside the existing data-network boundary.

1. Save the deployed binaries, configuration and a normal metadata checkpoint. Leave formatting disabled on existing data directories. Prepare the listeners, firewall and tunnels first. Upgrade one follower master at a time, then the leader. Keep both outbound switches on ORPC during this phase. Verify quorum, worker registration, journal progress and a client read/write before moving to the next node.
2. Roll workers one at a time and upgrade standalone transfer coordinators if used. Keep their original addresses. Exercise a block read/write and submit or query a transfer through its configured endpoint. Old clients can continue throughout.
3. Enable a canary gRPC client using the same offset and `use_legacy_orpc = false`. Write with each version and read the bytes back with the other. Switch client traffic gradually. Once all servers accept both transports, roll the outbound worker/master/transfer setting and then the journal setting to gRPC, one process and one journal peer at a time.
4. To roll back traffic, restore `use_legacy_orpc = true` and restart one process at a time. Keep dual listeners available for remaining gRPC clients. To roll back binaries, switch every outbound caller, including each journal peer, to ORPC first. Restore the saved binaries and their original configuration one worker or follower at a time and the leader last. Preserve the data directories. The exercised downgrade pair is the immediate baseline and candidate in the benchmark report. Check storage and application compatibility separately when crossing additional releases.
5. To retire ORPC control, first drain old clients, legacy transfer jobs and old journal connections. Removing the offset makes the configured master, journal and standalone transfer ports gRPC-only. Plan endpoint and firewall changes together. Worker block I/O and snapshot downloads continue to require ORPC.

For diagnosis, check the gRPC health service on each gRPC endpoint with its configured credentials. Check the master's `/metrics` endpoint for `journal_committed` and `journal_applied`, and inspect worker registration and transfer status. Legacy connection probes that speak ORPC must target the original or tunneled endpoint. A TCP connect alone cannot identify the responding protocol. During mixed operation log the selected client profile, endpoint and certificate errors. Watch both the gRPC and tunnel connection counts. An embedded transfer service follows the master profile.

### Legacy clients in TLS or mTLS clusters

Run a mutually authenticated TCP tunnel between the old component's network namespace and a dedicated server-side loopback listener. Keep the local backend accessible only to the tunnel and trusted processes in that namespace. The tunnel verifies both identities and owns peer-identity audit logs. The ORPC handler sees the local tunnel address. Configure the public gRPC service with its normal TLS/mTLS policy.

```toml
[master.grpc]
dual_port_offset = 100
legacy_tunnel_port = 17195
tls_enabled = true
require_client_auth = true
ca_cert_path = "/etc/curvine/tls/client-ca.crt"
server_cert_path = "/etc/curvine/tls/master.crt"
server_key_path = "/etc/curvine/tls/master.key"
```

For this example the master binds the legacy backend to `127.0.0.1:17195`, even if `ORPC_BIND_HOSTNAME` sets a public address. The tunnel can own the original public control port 8995 and forward authenticated connections to that backend. On the old client's host, configure its master address to a local tunnel entrance such as `127.0.0.1:18195`. Pin the expected identities and trust CA on both tunnels. The executable tunnel test below contains working stunnel configurations with `verifyChain`, `checkHost` and server-side `requireCert`.

On a new client using the fallback, retain the gRPC trust settings, enable `use_legacy_orpc`, and map each logical destination to its local authenticated tunnel. An absent entry fails the RPC. For example, the client-side TOML setting `legacy_tunnels = { "master.example:8995" = 18195 }` maps only that master. Configure a tunnel per peer for `journal.grpc`, and per worker or transfer endpoint for the processes that dial them. An old binary needs its endpoints or an isolated local forwarding network configured to route through those tunnels.

For a secured worker set `worker.grpc.legacy_tunnel_port` to a distinct local port. The public worker data listener continues to reject control calls. Place the authenticated legacy worker frontend on its own address or port and point its client-side tunnel there. Apply the same loopback backend pattern to standalone transfer and journal control. Shut down and drain the legacy client connections and tunnel before removing it. Block data and the dedicated snapshot listener retain their existing security requirements.

### Protobuf and persisted data

Against the resubmission baseline, the descriptor check covers 216 existing messages. The additions to existing messages are `WorkerAddressProto.control_rpc_port` (tag 6), `RaftPeerProto.snapshot_port` (tag 4), and `eraftpb.Message.commit_term` and `signed_priority` (tags 15 and 16). The new services and error details are separate definitions. The existing field types, labels, defaults, numbers, enums, oneofs and reservations match the baseline. Raft tag 14 keeps its previous name and type. Existing Raft persistence types remain in use through explicit conversions. ORPC transfer tasks and Raft redirect errors also contain positional bincode structs. Their worker and peer addresses retain their original binary layout. The new endpoint hints travel in protobuf and in human-readable configuration. The bincode tests compare bytes against the old layout, including a field following the nested address.

Old protobuf readers skip unknown fields. Prost does not retain unknown fields when decoding and re-encoding a message, so an older intermediary can discard new endpoint hints. Configure the rollout endpoints explicitly while old nodes remain. Keep field numbers stable, reserve deleted numbers and names, and use optional additions with safe defaults. A compatible message descriptor alone does not make HTTP/2 and ORPC framing interchangeable.

## TLS and reflection

With the default embedded transfer service, clients connect to the master
and use its `[master.grpc]` listener. To use a standalone transfer service,
set `transfer.endpoints` and configure that listener under `[transfer.grpc]`.
Worker and Raft listeners use `[worker.grpc]` and `[journal.grpc]`.
Outbound master, worker and transfer control clients use `[client.grpc]`. Raft uses `[journal.grpc]`
in both directions. These certificate settings protect native gRPC traffic. The
legacy tunnel has its own trust policy. Keep the ORPC data and snapshot
listeners on trusted networks.

```toml
[worker.grpc]
tls_enabled = true
server_cert_path = "/etc/curvine/tls/worker.crt"
server_key_path = "/etc/curvine/tls/worker.key"
ca_cert_path = "/etc/curvine/tls/client-ca.crt"
require_client_auth = true

[client.grpc]
tls_enabled = true
ca_cert_path = "/etc/curvine/tls/server-ca.crt"
client_cert_path = "/etc/curvine/tls/client.crt"
client_key_path = "/etc/curvine/tls/client.key"
```

Supply certificate and key paths together. The destination DNS name, or the
optional shared `domain_name` override, must match the certificate. Set
`client_ca_cert_path` on a component to use a separate CA for verifying
inbound client certificates. Restart components to load rotated credentials.

Health checks and optional reflection use the gRPC listeners and their TLS
policy. Raft uses tonic 0.14.9 and prost 0.14.4 on the wire, with explicit
conversions to the existing prost 0.11 runtime and persistence types.

The [control-plane benchmark and compatibility report](../curvine-tests/benchmark/control-plane/README.md) contains the reproducible workloads, measured results, three-master downgrade test and mTLS tunnel test.
