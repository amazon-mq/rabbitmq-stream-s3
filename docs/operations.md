# Operations

This document covers configuration, monitoring, and debugging of `rabbitmq_stream_s3` for operators and SREs. For the design of the system see [architecture.md](./architecture.md). For what to do when things go wrong see [failure-modes.md](./failure-modes.md).

## Configuration

All configuration goes in `rabbitmq.conf`. Application-environment style configuration is also supported but not documented here.

### Required: bucket and region

```ini
stream_s3.bucket = my-rabbitmq-streams-bucket
stream_s3.region = us-east-1
```

If `stream_s3.region` is not set, the plugin attempts to determine the region automatically via the EC2 instance metadata service.

### Endpoint overrides

Useful for S3-compatible storage or VPC endpoints.

The value is a *top-level domain*, not a full hostname. The plugin builds the connection host as `s3.<region>.<tld>` and addresses buckets virtual-hosted style, so requests go to `<bucket>.s3.<region>.<tld>` over TLS on port 443. Passing a full hostname yields a doubled host such as `s3.us-east-1.stream_s3.us-east-1.amazonaws.com`.

```ini
stream_s3.region = us-east-1
stream_s3.region_endpoints.us-east-1 = amazonaws.com
```

The default is `amazonaws.com`, and the China, US intelligence community, and European Sovereign Cloud partitions are already mapped, so an override is only needed for a domain you resolve yourself. To reach S3-compatible storage, pick such a domain and point `<bucket>.s3.<region>.<tld>` at your endpoint: `stream_s3.region = jepsen` with `stream_s3.region_endpoints.jepsen = local` gives the host `s3.jepsen.local`. See [`jepsen/jepsen.streams3/src/jepsen/streams3/db.clj`](../jepsen/jepsen.streams3/src/jepsen/streams3/db.clj) for a working MinIO configuration.

### Non-AWS endpoints

`stream_s3.endpoint` sets the endpoint host directly, replacing the `s3.<region>.<tld>` host derived from the region. Use it for stores whose endpoint carries no region. Addressing stays virtual-hosted, so requests go to `<bucket>.<endpoint>` over TLS on port 443, and the bucket must therefore resolve as a subdomain of the endpoint.

```ini
stream_s3.bucket = my-rabbitmq-streams-bucket
stream_s3.endpoint = storage.googleapis.com
stream_s3.streaming_upload = multipart
```

`stream_s3.region` is not needed alongside an endpoint. An endpoint host carries no region to match, so nothing is looked up from EC2 instance metadata - that would describe the instance rather than the store - and the region falls back to `auto`, the convention S3-compatible stores settled on for a credential scope with no region to name. Set it only if your store requires a particular scope.

Google Cloud Storage support is partial. See [object-store-portability.md](./object-store-portability.md) for what works, what does not, and the remaining work.

### Upload encoding

`stream_s3.streaming_upload` selects how a fragment's body is sent. `chunked`, the default, streams it as a single PUT using S3's aws-chunked encoding. `multipart` sends it as several ordinary PUTs.

aws-chunked is an S3 extension, and most other stores reject it, so set `multipart` for anything that is not S3 or an S3-compatible store that implements it:

```ini
stream_s3.streaming_upload = multipart
```

Multipart costs several requests per fragment instead of one, and an uploader holds a whole part rather than a chunk, so leave it at `chunked` where the store supports it.

### Authorization scheme

`stream_s3.auth` selects how requests are authorized. The default, `aws`, signs
them with SigV4 and is what S3 and any S3-compatible store taking HMAC keys
want. `bearer` sends an OAuth2 access token fetched from the cloud's metadata
server, for Google Cloud Storage and Azure Blob.

```ini
stream_s3.auth = bearer
stream_s3.bearer.provider = gcp
```

On GCP the token is scoped by the service account attached to the instance, so
nothing further is needed. On Azure, `stream_s3.bearer.resource` sets the
resource the token is requested for (default `https://storage.azure.com/`) and
`stream_s3.bearer.client_id` selects a user-assigned managed identity; leave it
unset to use the system-assigned one.

```ini
stream_s3.auth = bearer
stream_s3.bearer.provider = azure
stream_s3.bearer.client_id = 00000000-0000-0000-0000-000000000000
```

Bearer tokens avoid long-lived static secrets entirely, which matters beyond
preference: organizations can disable GCS interoperability HMAC keys with
`constraints/storage.restrictAuthTypes`, and Microsoft recommends disallowing
Shared Key on storage accounts. Where either applies, `bearer` is the only way
in.

### Azure Blob Storage

Azure Blob is not S3-compatible, so it is a separate backend rather than an endpoint override. Select it with `stream_s3.api`:

```ini
stream_s3.api = azure
stream_s3.azure.account = mystorageaccount
stream_s3.bucket = my-rabbitmq-streams-container
stream_s3.auth = bearer
stream_s3.bearer.provider = azure
```

`stream_s3.bucket` names the container. Requests go to `<account>.blob.core.windows.net` over TLS on port 443; the container is a path segment, not a subdomain. The container must already exist - the plugin never creates one.

`stream_s3.endpoint` replaces the `blob.core.windows.net` suffix for a sovereign cloud (`blob.core.chinacloudapi.cn`, `blob.core.usgovcloudapi.net`), keeping the account as a subdomain of it.

#### Azure authorization

A managed identity (`stream_s3.auth = bearer`) is the better choice and is described above. Where there is none - outside Azure, or against the emulator - `stream_s3.auth = azure` signs each request with the storage account key:

```ini
stream_s3.auth = azure
stream_s3.azure.account_key = <the storage account key>
stream_s3.allow_static_credentials = true
```

The key grants full access to the account, is stored in plaintext on disk and never rotates, so it sits behind the same `allow_static_credentials` opt-in as static AWS keys and is ignored without it. Microsoft recommends disallowing Shared Key on storage accounts, which makes a managed identity the only way in where that is set.

#### Differences from S3 worth knowing

- **Fragments upload as blocks.** Azure has no trailing checksum, so a fragment is sent as several `Put Block` requests each covered by a `content-md5`, then committed with one `Put Block List`. The fragment's CRC32 is recorded on the blob as `x-ms-meta-crc32`. `stream_s3.streaming_upload` does not apply.
- **Deletes are one request per key.** Azure has no multi-object delete, so the reaper and GC pay a request per object rather than one per thousand.
- **`stream_s3.account_id` and KMS settings do not apply.** They send `x-amz-` headers that Azure does not take; Azure encrypts at rest unconditionally.

#### Against the Azurite emulator

Azurite serves the real protocol over plain HTTP with the account in the path, which is what `stream_s3.azure.path_style` and the `stream_s3.http.*` settings are for. Only use this locally: without TLS, the account key crosses the network in the clear.

```ini
stream_s3.api = azure
stream_s3.auth = azure
stream_s3.azure.account = devstoreaccount1
stream_s3.azure.account_key = <the well-known Azurite development key>
stream_s3.azure.path_style = true
stream_s3.endpoint = 127.0.0.1
stream_s3.http.port = 10000
stream_s3.http.tls = false
stream_s3.allow_static_credentials = true
stream_s3.bucket = streams
```

### Credentials

The plugin resolves AWS credentials in this order:

1. Static credentials from `rabbitmq.conf` (`stream_s3.access_key_id` and `stream_s3.secret_key`), and only when `stream_s3.allow_static_credentials = true`. Off by default.
2. Container credentials endpoint (when `AWS_CONTAINER_CREDENTIALS_FULL_URI` is set).
3. EC2 instance metadata service (IMDSv2).

Static credentials are long-lived, stored in plaintext on disk, and never rotated, so they are intended for development and testing only. Production deployments should use an EC2 instance IAM role or container credentials. When `stream_s3.allow_static_credentials` is not `true`, configured static keys are ignored, a warning is logged, and the plugin falls back to container or instance credentials.

```ini
# Not recommended for production. Prefer IAM roles.
# The keys below are ignored unless this is set to true.
stream_s3.allow_static_credentials = true
stream_s3.access_key_id = AKIAIOSFODNN7EXAMPLE
stream_s3.secret_key = wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
```

### IAM permissions

The identity resolved above needs four S3 actions. Three are object-level and cover the data path; the fourth is bucket-level and is used only by the accessibility probe.

| Action | Resource scope | Purpose |
|---|---|---|
| `s3:PutObject` | `arn:aws:s3:::<bucket>/*` | upload fragments and manifests |
| `s3:GetObject` | `arn:aws:s3:::<bucket>/*` | read fragments and manifests |
| `s3:DeleteObject` | `arn:aws:s3:::<bucket>/*` | trim and retention |
| `s3:ListBucket` | `arn:aws:s3:::<bucket>` | bucket accessibility probe (`HeadBucket`) |

`s3:ListBucket` authorizes the `HeadBucket` request the [bucket accessibility check](#bucket-accessibility-checks) issues; S3 has no separate `HeadBucket` action. The upload and read paths never call it, so a policy scoped to only the three object-level actions is sufficient for tiering itself, but the accessibility probe will then report a false `access denied` (see [troubleshooting.md](./troubleshooting.md#nothing-is-tiered-to-the-remote-tier)). Grant `s3:ListBucket` to avoid that false signal.

A minimal illustrative policy (real deployments typically add KMS, transport, and VPC endpoint conditions):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::my-rabbitmq-streams-bucket/*"
    },
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": "arn:aws:s3:::my-rabbitmq-streams-bucket"
    }
  ]
}
```

### Bucket ownership

Optional. When an account ID is configured, every S3 request carries an `x-amz-expected-bucket-owner` header and S3 rejects the request with `403` unless the bucket is owned by that account. This prevents a request from silently reaching a bucket owned by someone else, for example when a bucket name is mistyped or a bucket name released by its owner is claimed by another account.

```ini
# AWS account ID that owns the data bucket.
# Type: binary. Default: not set (the header is not sent).
stream_s3.account_id = 123456789012
```

The value is not validated at startup: a wrong account ID makes every S3 request fail with `403`, which looks exactly like a credentials or bucket problem (see [troubleshooting.md](./troubleshooting.md#nothing-is-tiered-to-the-remote-tier)). Leave the setting out entirely rather than guessing at the value.

### Continuous Membership Reconciliation (CMR)

Mirrors [Quorum Queue CMR](https://www.rabbitmq.com/docs/quorum-queues#member-reconciliation) for streams.

```ini
# Whether membership should be periodically evaluated.
# Type: boolean. Default: false.
stream_s3.continuous_membership_reconciliation.enabled = true

# The desired size to which stream clusters should grow.
# Type: non-negative integer. Default: none.
stream_s3.continuous_membership_reconciliation.target_group_size = 3

# Whether to remove 'dangling' members which are no longer
# part of the RabbitMQ cluster.
# Type: boolean. Default: false.
stream_s3.continuous_membership_reconciliation.auto_remove = true

# Interval at which membership is evaluated, in milliseconds.
# Type: non-negative integer. Default: 3600000 (60 minutes).
stream_s3.continuous_membership_reconciliation.interval = 3600000

# Delay in milliseconds after which membership is evaluated
# following any trigger event, for example when a node joins the
# RabbitMQ cluster.
# Type: non-negative integer. Default: 10000 (10 seconds).
stream_s3.continuous_membership_reconciliation.trigger_interval = 10000
```

### Bucket accessibility checks

The plugin periodically probes whether the configured bucket exists and is usable with the current credentials (a `HeadBucket` request). A wrong or unreachable bucket does not stop a stream working: it keeps running on local disk and uploads fail and retry indefinitely, so the misconfiguration is otherwise nearly silent. The probe surfaces the condition via an `ERROR` log on the transition, the `rabbitmq_stream_s3_bucket_accessible` metric, and the `stream_s3_status` CLI command. It never blocks publishers, so a tiering misconfiguration cannot become a publishing outage.

The probe's `HeadBucket` request is authorized by `s3:ListBucket`, which the upload and read paths never use (see [IAM permissions](#iam-permissions)). A policy scoped to only the data path therefore makes this check report a false `access denied` even though tiering works; grant `s3:ListBucket` to avoid it.

```ini
# Whether the configured bucket's accessibility is periodically probed.
# Type: boolean. Default: true.
stream_s3.bucket_check.enabled = true

# Interval at which the bucket is probed, in milliseconds.
# Type: non-negative integer. Default: 300000 (5 minutes).
stream_s3.bucket_check.interval = 300000
```

### Automatic garbage collection

Garbage collection reclaims dangling S3 objects (see [Garbage collection](#garbage-collection)). It can run automatically on an interval in addition to the on-demand `stream_s3_gc` CLI command. Automatic GC is off by default: a full sweep lists every object under `rabbitmq/stream/` and makes strongly-consistent metadata reads, and the objects it reclaims (for example a straggler from an upload that completes after a stream's deletion sweep, or objects a deletion could not remove) are not urgent.

Each node runs its own timer, but a non-blocking cluster-wide lock ensures only one node sweeps per round, so a larger cluster does not multiply the sweep cost. There is no fixed leader; the sweep survives the loss of any node.

```ini
# Whether a GC sweep runs automatically on an interval.
# Type: boolean. Default: false.
stream_s3.gc.enabled = true

# Interval between automatic GC sweeps, in milliseconds.
# Type: positive integer. Default: 86400000 (24 hours).
stream_s3.gc.interval = 86400000

# Mode the automatic sweep runs in. `dry_run` only identifies and logs
# dangling objects, without reclaiming them.
# Type: dry_run | delete. Default: delete.
stream_s3.gc.mode = delete
```

### Manifest history

The manifest history keeps old manifest roots for a grace period, together with the group objects they reference, so that you can look at the remote tier's earlier states when debugging. Each root records the root it replaced, and the roots' keys sort in commit order. Fragments are still deleted when retention drops them, so an old root can reference fragments that are gone. See [Manifest](./manifest.md#history).

A busy stream commits a root about once per `persist_interval_ms`, so a grace period of 72 hours keeps up to about 130,000 roots per stream, typically tens of KiB each.

```ini
# How long old manifest roots are kept after the root that replaced them
# was committed, in milliseconds. 0 keeps only the current root.
# Type: non-negative integer. Default: 0.
stream_s3.manifest_history.grace_period = 259200000
```

After the grace period is set back to 0, the kept roots are deleted after the stream's next commit, so an idle stream keeps them until it commits again. That commit records itself as the oldest kept root, the root reaper then deletes the roots below it and the group objects only they referenced, and the history is dropped once nothing is left below the current root.

### Tuning the upload path

```ini
# Target byte size at which the replica reader cuts a fragment.
# Smaller values produce more S3 PUTs and more manifest entries.
# Larger values reduce request rate but slow time-to-S3 for low-throughput
# streams. Default: 64 MiB.
stream_s3.fragment_target_size = 67108864

# Number of applied fragments after which a manifest persist is triggered.
# Lower values shorten the durability window; higher values reduce
# manifest PUT rate. Default: 5.
stream_s3.persist_threshold = 5

# Maximum time between manifest persists, in milliseconds.
# Bounds the persist window when fragments arrive slowly. Default: 2000.
stream_s3.persist_interval_ms = 2000

# Manifest-tree branching factor: the number of same-kind leading entries in
# the manifest root that triggers factoring them into a group of the next
# kind. Smaller values reduce memory footprint but increase remote-tier
# requests during factoring and search; larger values do the reverse.
# Default: 1024.
stream_s3.rebalance_threshold = 1024

# Byte-rate ceiling applied by the per-node governor across all streams.
# When unlimited, the governor does not pace transfers. Set to a fraction
# of instance bandwidth on managed deployments to avoid contention with
# other traffic. Default: unlimited.
#
# The ceiling is a long-run average. A single transfer larger than the
# internal burst allowance (a fragment can exceed its target size when a
# large chunk lands at the end) is still admitted, on credit, and the
# governor throttles subsequent transfers to repay it; it never stalls.
# The `governor_oversized_admissions` metric counts such transfers: a
# persistently climbing value means the configured rate is low relative
# to fragment sizes.
stream_s3.max_transfer_bytes_per_sec = unlimited

# Burst allowance (in bytes) the governor's token bucket may accumulate
# while idle, ignored when the rate above is unlimited. Raising it lets
# more traffic through immediately after an idle period, at the cost of
# a larger momentary spike above the average rate. Default: rate / 5
# (a 5-second reservoir at the configured rate).
stream_s3.max_transfer_burst_bytes = 10485760
```

### Tuning the remote read path

These bound what one consumer reading from S3 may fetch. What a reader runs at is searched for from the throughput it measures, so most of them are ceilings rather than operating points.

```ini
# Bytes per range GET. Fixed rather than adaptive: a single S3 connection
# transfers at roughly the same rate whatever range size is asked of it, so
# what scales a reader's bandwidth is the number of requests in flight
# rather than their size. Note that max_memory below defaults to a multiple
# of this, so raising it raises a reader's memory bound in step unless
# max_memory is also set. Default: 4 MiB.
stream_s3.prefetch.request_size = 4194304

# Bytes one reader may hold, buffered and in flight together. Half of it is
# what fetching may commit and the other half is the buffer's. The fetching
# half is spent on requests, so it allows max_memory / 2 / request_size of
# them. Default: 64 x request_size, so 256 MiB at the default request size.
stream_s3.prefetch.max_memory = 268435456

# The most range GETs one reader may have in flight. A ceiling rather than
# the operating point, and also a reader's share of the HTTP connection
# pool.
# Type: positive integer. Default: 64.
stream_s3.prefetch.max_depth = 64

# Whether a reader searches for its concurrency from the throughput it
# measures. Off, every reader runs at inflight_initial for its whole life,
# which is what to set before taking a throughput measurement that has to be
# reproducible.
# Type: boolean. Default: true.
stream_s3.prefetch.auto_tune = true

# Requests in flight a reader runs at with auto_tune off. Not consulted
# while the search is on.
# Type: positive integer. Default: 32.
stream_s3.prefetch.inflight_initial = 32
```

All five are read when a reader starts, which is when a consumer begins reading the remote tier. Changing one leaves readers already running on the values they started with, so a consumer part-way through a backlog keeps its old sizing until it reattaches.

### Read-path integrity

```ini
# Whether to validate CRC32 checksums when reading chunk data from the
# remote tier (S3). When enabled, each chunk read by a consumer from S3
# is verified against the CRC in its header before delivery. This catches
# corruption introduced after upload (bit rot in S3, HTTP response
# corruption not caught by TCP checksums). The cost is one erlang:crc32/1
# call per chunk on the consumer read path.
# Type: boolean. Default: false.
stream_s3.verify_crc_on_read = false
```

Osiris does not validate CRC when sending chunk data to consumers via `send_file` or the chunk iterator. The CRC in each chunk header is validated on the write path (when replicas accept chunks) and during `read_chunk/1`, but not on the streaming read paths used for consumer delivery. This setting adds validation on the remote read path where data has traversed an additional network hop (S3) beyond the original replication. A chunk that fails the check is logged at error level and counted in `rabbitmq_stream_s3_crc_validation_failures`, and the reading process exits, which closes the consumer's connection.

### Conditional writes

Every object the plugin uploads has a random 32-bit UID in its key, so two uploads at the same offset normally write to different keys. If they pick the same UID, the second upload replaces the first. With conditional writes enabled, every upload sends `If-None-Match: *` and the store refuses to replace an existing object. The plugin treats the refusal as a transient error and retries with a new UID.

Conditional writes are off by default because support for the header varies between S3-compatible stores. Amazon S3, Cloudflare R2 and MinIO support it. Some stores ignore it without returning an error, which leaves the plugin unprotected without any visible sign, so confirm that the store honours the header before enabling this.

```ini
# Whether uploads refuse to replace an existing object.
# Type: boolean. Default: false.
stream_s3.conditional_writes.enabled = true
```

### Server-side encryption

The plugin sends an `x-amz-server-side-encryption: AES256` header on every PUT request. This is a no-op on default S3 buckets (S3 encrypts all objects with SSE-S3 automatically) but satisfies bucket policies or SCPs that deny uploads without an explicit encryption header.

When the bucket requires SSE-KMS, configure the key ARN:

```ini
# KMS key ARN for server-side encryption. When set, the plugin uses
# SSE-KMS (aws:kms) instead of SSE-S3 (AES256) for all uploads.
# Type: binary. Default: not set (uses AES256).
stream_s3.kms_key_id = arn:aws:kms:us-east-1:123456789012:key/example-key-id
```

#### Encryption context

When a KMS key is configured, every upload carries an [encryption context](https://docs.aws.amazon.com/kms/latest/developerguide/concepts.html#encrypt_context). KMS records it in its CloudTrail entry for the operation, so the audit trail says which stream the data belongs to. The plugin always includes the stream ID under the `stream_id` key, and S3 appends its own `aws:s3:arn` pair on top of any context supplied on the request (see [Encryption context](https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingKMSEncryption.html#encryption-context): "Amazon S3 appends the default encryption context of `aws:s3:arn` to the one that you provide"). Any number of additional pairs can be configured:

```ini
# Pairs to add to the SSE-KMS encryption context of every uploaded object.
# The name after the prefix is the context key. Has no effect unless
# stream_s3.kms_key_id is also set.
# Type: binary. Default: none.
stream_s3.kms_encryption_context.cluster = eu-prod-1
stream_s3.kms_encryption_context.department = payments
```

`rabbitmq.conf` reads a dot as a nesting separator, so a context key which contains one is written with the dots escaped:

```ini
stream_s3.kms_encryption_context.com\.example\.tenant = acme
```

A pair configured as `stream_s3.kms_encryption_context.stream_id` replaces the stream ID with a fixed value.

S3 stores the context with the object and re-supplies it to KMS on read, so consumers need no configuration of their own. Because the context differs per stream, a key policy or grant that constrains it has to match on the keys (`kms:EncryptionContextKeys`) or on the pairs that are the same for every object, not on an exact context. Check the policy and grants of a KMS key that already exists before pointing the plugin at it: a grant with an `EncryptionContextEquals` constraint, or a policy that matches the context keys against `aws:s3:arn` alone, denies `GenerateDataKey` once the plugin sends pairs of its own, and uploads stop.

Configure the same pairs on every node of a cluster. Each node reads fragments uploaded by the other nodes, and KMS evaluates a key policy condition on `Decrypt` as well as on `GenerateDataKey`, so a value which differs per node, such as a node name or an availability zone, means one node cannot read what another wrote as soon as a policy conditions on it.

On a bucket with [S3 Bucket Keys](https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucket-key.html) enabled, S3 serves most uploads from a cached bucket-level key rather than calling KMS, and the KMS CloudTrail events that remain name the bucket ARN rather than the object ARN. The context is still stored with each object, but there is no longer a KMS event per operation for it to annotate.

For more information on S3 server-side encryption options, see [Protecting data with server-side encryption](https://docs.aws.amazon.com/AmazonS3/latest/userguide/serv-side-encryption.html).

## Monitoring

The plugin exposes its metrics via Prometheus through the existing `rabbitmq_prometheus` plugin. Enabling `rabbitmq_stream_s3` implicitly enables `rabbitmq_prometheus`, which opens the Prometheus metrics endpoint on port 15692 (TCP) or 15691 (TLS).

### Endpoints

| Endpoint                   | Use it for                                                                         |
|----------------------------|------------------------------------------------------------------------------------|
| `/metrics`                 | Default scrape target. Per-stream gauges are combined into per-node aggregates, see below. Per-stream counters are not summed (this would violate Prometheus monotonicity when streams are deleted); their cluster-wide value is published as a node-level shadow counter with a `module=` label. |
| `/metrics/per-object`      | Per-stream metrics with `queue=` and `vhost=` labels. Cardinality scales with stream count, so scrape less often. |

The plugin's metrics follow the same convention as core RabbitMQ: aggregate metrics on the default endpoint, per-object metrics on the per-object endpoint. Dashboards built against the default endpoint do not break when the cluster grows to many streams.

### Metric prefix and labels

All metrics use the `rabbitmq_stream_s3_` prefix. Per-module metrics carry a `module` label identifying the source. Per-stream metrics on `/metrics/per-object` add `vhost=` and `queue=` labels. The aggregate values on `/metrics` carry no per-stream label.

Most per-stream gauges are summed into their aggregate on `/metrics`. The exceptions are the gauges whose sum has no meaning:

| Metric                                           | Aggregate on `/metrics`                                      |
|--------------------------------------------------|--------------------------------------------------------------|
| `rabbitmq_stream_s3_last_persist_timestamp_ms`   | Maximum: the most recent persist of any stream               |
| `rabbitmq_stream_s3_manifest_first_timestamp_ms` | Minimum over non-empty streams, or 0 when all are empty      |
| `rabbitmq_stream_s3_upload_stalled_offset`       | Maximum: non-zero when any stream is stalled past its first fragment |
| `rabbitmq_stream_s3_manifest_first_offset`       | Not emitted: offsets of different streams cannot be compared |
| `rabbitmq_stream_s3_manifest_next_offset`        | Not emitted: offsets of different streams cannot be compared |

### Replica reader (per-stream, also aggregated on default endpoint)

Owned by `rabbitmq_stream_s3_replica_reader`. Each writer-node replica reader owns one counter set per stream.

#### Upload counters

| Metric                              | Type    | Description                                                       |
|-------------------------------------|---------|-------------------------------------------------------------------|
| `rabbitmq_stream_s3_transfers_completed`               | counter | Fragment uploads that succeeded                                   |
| `rabbitmq_stream_s3_transfers_failed`                  | counter | Fragment uploads that failed for any reason                       |
| `rabbitmq_stream_s3_transfer_retries`                  | counter | Fragment upload retries scheduled (transient and non-transient errors) |
| `rabbitmq_stream_s3_nontransient_transfer_retries`     | counter | Fragment upload retries for a confirmed-but-non-transient error (a checksum mismatch, an unexpected 4xx); the pipeline stalls at that offset until the fragment is durable |
| `rabbitmq_stream_s3_bytes_transferred`                 | counter | Total payload bytes uploaded                                      |
| `rabbitmq_stream_s3_groups_created`                    | counter | Group manifest objects uploaded                                   |
| `rabbitmq_stream_s3_kilo_groups_created`               | counter | Kilo-group manifest objects uploaded                              |
| `rabbitmq_stream_s3_mega_groups_created`               | counter | Mega-group manifest objects uploaded                              |
| `rabbitmq_stream_s3_roots_created`                     | counter | Root manifest objects uploaded (one per successful persist)       |
| `rabbitmq_stream_s3_transfers_in_flight`               | gauge   | Fragments cut and submitted that have not yet completed           |
| `rabbitmq_stream_s3_upload_stalled_offset`             | gauge   | Offset at which the pipeline is stalled on a non-transient error, or 0 when not stalled. A stall on a stream's first fragment also reads 0, since that fragment starts at offset 0; the stalled-pipeline alert below catches it through its retry clause |

#### Pipeline (drain to persist)

These metrics decompose disk-resident bytes by their position in the upload pipeline. See [Investigating disk pressure](#investigating-disk-pressure) for the operational use case.

| Metric                              | Type    | Description                                                       |
|-------------------------------------|---------|-------------------------------------------------------------------|
| `rabbitmq_stream_s3_bytes_drained_total`               | counter | Cumulative bytes drained from osiris by the replica reader        |
| `rabbitmq_stream_s3_bytes_persisted_total`             | counter | Cumulative bytes whose fragment manifest update has succeeded     |
| `rabbitmq_stream_s3_bytes_in_assembly`                 | gauge   | Bytes drained but not yet cut into a fragment (stage 1)           |
| `rabbitmq_stream_s3_bytes_in_transfer`                 | gauge   | Bytes in fragments at the governor or being uploaded (stage 2)    |
| `rabbitmq_stream_s3_bytes_in_persist`                  | gauge   | Bytes in uploaded fragments waiting on a manifest persist (stage 3) |

#### Persist counters

| Metric                              | Type    | Description                                                       |
|-------------------------------------|---------|-------------------------------------------------------------------|
| `rabbitmq_stream_s3_persists_completed`                | counter | Manifest persists (S3 + Khepri) that succeeded                    |
| `rabbitmq_stream_s3_persists_failed`                   | counter | Manifest persists that failed                                     |
| `rabbitmq_stream_s3_persist_conflicts`                 | counter | Persists rejected by Khepri's optimistic lock (competing writer)  |
| `rabbitmq_stream_s3_last_persist_timestamp_ms`         | gauge   | Wall-clock time of the last successful persist                    |

#### Manifest gauges

| Metric                              | Type    | Description                                                       |
|-------------------------------------|---------|-------------------------------------------------------------------|
| `rabbitmq_stream_s3_manifest_first_offset`             | gauge   | Offset of the oldest record in the remote tier                    |
| `rabbitmq_stream_s3_manifest_next_offset`              | gauge   | Next offset to upload to the remote tier                          |
| `rabbitmq_stream_s3_manifest_first_timestamp_ms`       | gauge   | Timestamp of the oldest record (ms since epoch, or 0 when empty)  |
| `rabbitmq_stream_s3_remote_bytes`                      | gauge   | Total bytes of segment data stored in the remote tier             |
| `rabbitmq_stream_s3_remote_messages`                   | gauge   | Approximate record count (next_offset - first_offset)             |

#### Resolution and recovery

| Metric                              | Type    | Description                                                       |
|-------------------------------------|---------|-------------------------------------------------------------------|
| `rabbitmq_stream_s3_manifests_resolved`                | counter | Times a non-empty manifest was resolved on startup                |
| `rabbitmq_stream_s3_manifests_resolved_empty`          | counter | Times an empty manifest was resolved on startup: a new stream, one that has not persisted a manifest, or one whose manifest reconciliation reset |
| `rabbitmq_stream_s3_manifest_resolution_failures`      | counter | Resolutions, reconciliations with the leader's log, and openings of the leader's log afterwards that failed and were retried instead of resolving empty |
| `rabbitmq_stream_s3_local_log_ahead_recoveries`        | counter | Times the replica reader discarded the remote manifest because the local log starts at or past its next offset: retention deleted un-uploaded data, or a new leader's log starts there in an older epoch |
| `rabbitmq_stream_s3_remote_tier_ahead_recoveries`      | counter | Times the replica reader discarded the remote manifest because no chunk in it is on the leader's timeline (after a leader election or data-directory loss) |
| `rabbitmq_stream_s3_timeline_truncations`              | counter | Times the replica reader cut the tail of the remote manifest because it had diverged from the leader's timeline |
| `rabbitmq_stream_s3_roots_expired`                     | counter | Kept manifest roots whose grace period passed, to be deleted by the root reaper |
| `rabbitmq_stream_s3_manifest_regressions`              | counter | Persists refused because the new manifest's first or next offset is below the committed one's. Any increase is a bug, and the stream stops tiering until it is fixed |

#### Retention

| Metric                                  | Type    | Description                                                       |
|-----------------------------------------|---------|-------------------------------------------------------------------|
| `rabbitmq_stream_s3_local_tier_retention_evaluations`      | counter | Local tier retention evaluations                                  |
| `rabbitmq_stream_s3_remote_tier_retention_evaluations`     | counter | Remote tier retention evaluations                                 |
| `rabbitmq_stream_s3_remote_tier_retention_failures`        | counter | Remote tier retention evaluations that failed                     |
| `rabbitmq_stream_s3_fragments_deleted`                     | counter | Fragment objects deleted by remote retention                      |
| `rabbitmq_stream_s3_groups_deleted`                        | counter | Group objects deleted by remote retention                         |
| `rabbitmq_stream_s3_kilo_groups_deleted`                   | counter | Kilo-group objects deleted by remote retention                    |
| `rabbitmq_stream_s3_mega_groups_deleted`                   | counter | Mega-group objects deleted by remote retention                    |

### Governor (per-node)

Owned by `rabbitmq_stream_s3_governor`. Single counter set per node, no per-stream variant.

| Metric                              | Type    | Description                                                       |
|-------------------------------------|---------|-------------------------------------------------------------------|
| `rabbitmq_stream_s3_governor_submissions_received`     | counter | Total transfer submissions received                               |
| `rabbitmq_stream_s3_governor_oversized_admissions`     | counter | Transfers admitted on credit because they exceed the burst allowance; a persistently climbing value means the configured rate is low relative to fragment sizes |
| `rabbitmq_stream_s3_governor_dropped_dead_replyto`     | counter | Submissions dropped because the requester was already dead, either at intake or while queued behind the token bucket; expected to climb during stream deletion or replica-reader restarts, and not an error |
| `rabbitmq_stream_s3_governor_tasks_in_flight`          | gauge   | Transfer tasks currently executing                                |
| `rabbitmq_stream_s3_governor_pending_submissions`      | gauge   | Submissions queued waiting for token-bucket capacity              |

Both governor gauges are derived from the state they describe rather than incremented and decremented, so they self-heal after a governor crash instead of ratcheting. See the Derived gauges section of the `rabbitmq_stream_s3_governor` moduledoc, and [conventions.md](./conventions.md#derived-gauges).

A transfer is cancelled when its requester dies (any death: crash, restart, or stream deletion) or when the replica reader explicitly cancels it. Cancellation reaches both queued and running work: queued submissions are dropped without spending tokens, and running tasks are killed. Queued drops for a dead requester are counted in `governor_dropped_dead_replyto`; an explicit cancel is not counted, since nothing went wrong.

### Reaper (per-node)

Owned by `rabbitmq_stream_s3_reaper`.

| Metric                              | Type    | Description                                                       |
|-------------------------------------|---------|-------------------------------------------------------------------|
| `rabbitmq_stream_s3_objects_deleted`                   | counter | S3 objects confirmed deleted via the reaper |
| `rabbitmq_stream_s3_objects_delete_failed`             | counter | Objects the reaper could not confirm deleted (a DeleteObjects partial or whole-request failure); left for orphan GC |
| `rabbitmq_stream_s3_objects_delete_requested_retention` | counter | Objects submitted for deletion because remote retention removed them from the manifest |
| `rabbitmq_stream_s3_objects_delete_requested_old_root` | counter | Objects submitted for deletion because a commit replaced the root |
| `rabbitmq_stream_s3_objects_delete_requested_root_expiry` | counter | Objects submitted for deletion because the grace period of a kept root passed |
| `rabbitmq_stream_s3_objects_delete_requested_truncation` | counter | Objects submitted for deletion because reconciliation cut the manifest after a chunk |
| `rabbitmq_stream_s3_objects_delete_requested_reset` | counter | Objects submitted for deletion because reconciliation discarded the manifest |
| `rabbitmq_stream_s3_objects_delete_requested_abandoned` | counter | Objects submitted for deletion because the change they were uploaded for was not committed |
| `rabbitmq_stream_s3_objects_delete_requested_gc` | counter | Objects submitted for deletion because orphan GC found them |
| `rabbitmq_stream_s3_objects_delete_requested_stream_deletion` | counter | Objects submitted for deletion because their stream was deleted |

### Lister (per-node)

Owned by `rabbitmq_stream_s3_lister`.

| Metric                              | Type    | Description                                                       |
|-------------------------------------|---------|-------------------------------------------------------------------|
| `rabbitmq_stream_s3_streams_deleted`                   | counter | Streams whose deletion ran to completion                          |

### Manifest replica (per-node)

Owned by `rabbitmq_stream_s3_manifest_replica`.

| Metric                              | Type    | Description                                                       |
|-------------------------------------|---------|-------------------------------------------------------------------|
| `rabbitmq_stream_s3_resyncs_requested`                | counter | Re-syncs a replica requested after a manifest broadcast gap or epoch mismatch |
| `rabbitmq_stream_s3_syncs_rejected`                   | counter | Syncs a replica dropped because they were older than the cached epoch or sequence |

### S3 API (per-node)

Owned by `rabbitmq_stream_s3_api`. One counter set per node.

| Metric                              | Type    | Description                                                       |
|-------------------------------------|---------|-------------------------------------------------------------------|
| `rabbitmq_stream_s3_get`                               | counter | Full-object GET requests                                          |
| `rabbitmq_stream_s3_get_range`                         | counter | Range GET requests                                                |
| `rabbitmq_stream_s3_put`                               | counter | PUT requests                                                      |
| `rabbitmq_stream_s3_delete_many`                       | counter | Multi-object DELETE requests                                      |
| `rabbitmq_stream_s3_delete_one`                        | counter | Single-object DELETE requests                                     |
| `rabbitmq_stream_s3_list`                              | counter | LIST requests                                                     |
| `rabbitmq_stream_s3_bytes_received`                    | counter | Total bytes received from S3                                      |
| `rabbitmq_stream_s3_bytes_sent`                        | counter | Total bytes sent to S3                                            |

### S3 API histogram

| Metric                                       | Description                                                       |
|----------------------------------------------|-------------------------------------------------------------------|
| `rabbitmq_stream_s3_request_duration_seconds{kind="read"}`      | GET request duration (full-object and range)                      |
| `rabbitmq_stream_s3_request_duration_seconds{kind="write"}`     | PUT/POST/DELETE request duration                                  |

Buckets: 10ms, 50ms, 100ms, 250ms, 500ms, 1s, 2.5s, 5s, 10s, +Inf.

### S3 transport (per-node)

Owned by `rabbitmq_stream_s3_api_aws`.

| Metric                              | Type    | Description                                                       |
|-------------------------------------|---------|-------------------------------------------------------------------|
| `rabbitmq_stream_s3_active_requests`                   | gauge   | Current in-flight S3 requests                                     |
| `rabbitmq_stream_s3_total_requests`                    | counter | Total S3 API requests (includes internal pagination)              |
| `rabbitmq_stream_s3_response_403`                      | counter | HTTP 403 responses                                                |
| `rabbitmq_stream_s3_response_500`                      | counter | HTTP 500 responses                                                |
| `rabbitmq_stream_s3_response_503`                      | counter | HTTP 503 responses                                                |
| `rabbitmq_stream_s3_request_timeouts`                  | counter | Request timeouts                                                  |

### Bucket monitor (per-node)

Owned by `rabbitmq_stream_s3_bucket_monitor`. One counter set per node.

| Metric                              | Type    | Description                                                       |
|-------------------------------------|---------|-------------------------------------------------------------------|
| `rabbitmq_stream_s3_bucket_accessible`                 | gauge   | Whether the configured bucket exists and is usable with the current credentials: 1 when accessible, 0 when not (it does not exist or access was denied). Starts at 1 until the first probe completes |

### HTTP connection pools (per-node, per-pool)

Owned by `rabbitmq_stream_s3_api_aws_pool`. Each metric is labeled with `pool` (the pool name).

| Metric                              | Type    | Description                                                       |
|-------------------------------------|---------|-------------------------------------------------------------------|
| `rabbitmq_stream_s3_checkouts`                         | counter | Connections checked out                                           |
| `rabbitmq_stream_s3_checkins`                          | counter | Connections returned                                              |
| `rabbitmq_stream_s3_checkout_queued`                   | counter | Checkouts that had to wait                                        |
| `rabbitmq_stream_s3_checkout_cancelled`                | counter | Checkouts cancelled before being satisfied                        |

### Khepri metadata store (per-node)

Owned by `rabbitmq_stream_s3_db`.

| Metric                              | Type    | Description                                                       |
|-------------------------------------|---------|-------------------------------------------------------------------|
| `rabbitmq_stream_s3_sproc_triggers`                    | counter | Khepri stored procedure triggers                                  |
| `rabbitmq_stream_s3_gets`                              | counter | Khepri get requests                                               |
| `rabbitmq_stream_s3_puts`                              | counter | Khepri put requests                                               |
| `rabbitmq_stream_s3_put_successes`                     | counter | Successful Khepri puts                                            |
| `rabbitmq_stream_s3_put_conflicts`                     | counter | Khepri put conflicts                                              |
| `rabbitmq_stream_s3_put_not_founds`                    | counter | Khepri put-not-found errors                                       |
| `rabbitmq_stream_s3_put_errors`                        | counter | Khepri put errors                                                 |

### Log reader (per-node)

Owned by `rabbitmq_stream_s3_log_reader`.

| Metric                              | Type    | Description                                                       |
|-------------------------------------|---------|-------------------------------------------------------------------|
| `rabbitmq_stream_s3_remote_init`                       | counter | Readers initialized in remote mode                                |
| `rabbitmq_stream_s3_local_init`                        | counter | Readers initialized in local mode                                 |
| `rabbitmq_stream_s3_remote_close`                      | counter | Remote readers closed                                             |
| `rabbitmq_stream_s3_local_close`                       | counter | Local readers closed                                              |
| `rabbitmq_stream_s3_resolve_remote_first`              | counter | Offset specs resolved to remote tier (first)                      |
| `rabbitmq_stream_s3_resolve_remote_next`               | counter | Offset specs resolved to remote tier (next)                       |
| `rabbitmq_stream_s3_resolve_remote_last`               | counter | Offset specs resolved to remote tier (last)                       |
| `rabbitmq_stream_s3_resolve_remote_offset`             | counter | Offset specs resolved to remote tier (absolute offset)            |
| `rabbitmq_stream_s3_resolve_remote_timestamp`          | counter | Offset specs resolved to remote tier (timestamp)                  |
| `rabbitmq_stream_s3_resolve_local`                     | counter | Offset specs resolved to local tier                               |
| `rabbitmq_stream_s3_resolve_duration_ms`               | counter | Total ms spent resolving offset specs                             |
| `rabbitmq_stream_s3_resolve`                           | counter | Number of offset spec resolutions                                 |
| `rabbitmq_stream_s3_remote_reader_restart`             | counter | Remote tier readers restarted after an unexpected exit            |
| `rabbitmq_stream_s3_resolve_failed_closed`             | counter | Offset spec resolutions failed closed on a pending (unresolved) manifest |
| `rabbitmq_stream_s3_remote_tier_gaps`                  | counter | Consumers closed because the next remote fragment did not start where the last chunk they read ended, and retention does not explain it. Any increase is a bug or lost data |
| `rabbitmq_stream_s3_crc_validation_failures`           | counter | Remote tier chunk reads that failed CRC validation; only counted when `verify_crc_on_read` is enabled |

### Remote reader (per-node)

Owned by `rabbitmq_stream_s3_remote_reader`. One counter set per node, summed across consumers.

| Metric                              | Type    | Description                                                       |
|-------------------------------------|---------|-------------------------------------------------------------------|
| `rabbitmq_stream_s3_buffer_hit`                        | counter | Reads served from prefetch buffer                                 |
| `rabbitmq_stream_s3_buffer_miss`                       | counter | Reads that had to await async data                                |
| `rabbitmq_stream_s3_fragment_transition`               | counter | Number of transitions between fragments                           |
| `rabbitmq_stream_s3_requests_in_flight`                | gauge   | Async requests currently executing                                |
| `rabbitmq_stream_s3_read_duration_ms`                  | counter | Total ms spent in `read/4,5` calls                                |
| `rabbitmq_stream_s3_read`                              | counter | Number of reads                                                   |
| `rabbitmq_stream_s3_remote_reader_total_requests`      | counter | S3 requests initiated                                             |
| `rabbitmq_stream_s3_remote_reader_fatal_errors`        | counter | Remote readers stopped by a non-retryable S3 error                |
| `rabbitmq_stream_s3_remote_reader_referenced_fragment_missing` | counter | Remote readers stopped because a fragment the manifest references is missing. Any increase means data in the remote tier was lost |
| `rabbitmq_stream_s3_remote_reader_inflight_target`     | gauge   | Requests a remote reader is aiming to keep in flight               |
| `rabbitmq_stream_s3_remote_reader_fetch_rate_bytes`    | gauge   | Bytes/s S3 delivered over the last sample                          |
| `rabbitmq_stream_s3_remote_reader_serve_rate_bytes`    | gauge   | Bytes/s handed to the consumer over the last sample                |
| `rabbitmq_stream_s3_remote_reader_committed_bytes`     | gauge   | Bytes asked of S3 and not yet received                             |
| `rabbitmq_stream_s3_remote_reader_fetch_ceiling_bytes` | gauge   | Bytes a reader may currently have committed to fetching            |
| `rabbitmq_stream_s3_remote_reader_buffered_bytes`      | gauge   | Bytes held that the consumer has not read                          |
| `rabbitmq_stream_s3_remote_reader_memory_ceiling_bytes`| gauge   | Bytes a reader may hold in total, buffered and in flight           |

### Why a reader is not fetching harder

Every placement pass ends on exactly one bound and increments one counter, so
their shares say what governs a reader. Each names the setting that would raise
it, except the last two, which no setting raises.

| Metric                                                          | The bound that stopped the pass                          |
|-----------------------------------------------------------------|----------------------------------------------------------|
| `rabbitmq_stream_s3_remote_reader_prefetch_stall_target`        | The concurrency target. The search will not raise it past what the fetch budget can spend, which at the defaults is lower than `prefetch_max_depth`, so raise half `prefetch_max_memory` first and `prefetch_max_depth` only if the depth cap is what binds |
| `rabbitmq_stream_s3_remote_reader_prefetch_stall_depth`         | `prefetch_max_depth` itself                              |
| `rabbitmq_stream_s3_remote_reader_prefetch_stall_fetch_budget`  | Half `prefetch_max_memory`, the cap on what may be committed |
| `rabbitmq_stream_s3_remote_reader_prefetch_stall_buffer`        | The memory ceiling: the consumer is far behind           |
| `rabbitmq_stream_s3_remote_reader_prefetch_stall_reach`         | Nothing left to ask for - the manifest or look-ahead ran out |
| `rabbitmq_stream_s3_remote_reader_prefetch_stall_peek_failed`   | A look-ahead group fetch is failing                      |

An idle reader emits none of these: a reader with no read in hand and nothing
outstanding is finished rather than stalled.

Read `committed_bytes` against `fetch_ceiling_bytes` for the fetch side, and
`buffered_bytes` plus `committed_bytes` against `memory_ceiling_bytes` for the
memory side. The memory bound is on the sum rather than on the buffer alone, so
reading `buffered_bytes` against the ceiling on its own reports headroom that is
not there. `prefetch_stall_fetch_budget` and `prefetch_stall_buffer` say which
of the two a reader is actually held by.

## Dashboards

A reference Grafana dashboard ships with the plugin at [`grafana/RabbitMQ-Stream-Tiered-Storage.json`](../grafana/RabbitMQ-Stream-Tiered-Storage.json). The dashboard scrapes the default `/metrics` endpoint and uses the folded aggregate values so it works regardless of stream count.

### Recommended alerting

The numbers below are starting points. Tune for your traffic patterns.

- **Disk capacity.** Alert externally on the node's filesystem fill ratio (typically via `node_exporter` or the equivalent). When the alert fires, [Investigating disk pressure](#investigating-disk-pressure) walks through the plugin's pipeline gauges to attribute the cause to a specific upload-path stage.
- **Persistent transfer failures.** `rate(rabbitmq_stream_s3_transfers_failed[5m]) > 0` for more than ten minutes. Sustained failures usually mean S3 connectivity, throttling, or credentials problems.
- **Persist conflicts.** `rate(rabbitmq_stream_s3_persist_conflicts[5m]) > 0`. A non-zero rate indicates competing writers, likely from a partition or a struggling leader election.
- **Stuck uploads.** `rabbitmq_stream_s3_transfers_in_flight` non-zero and `rate(rabbitmq_stream_s3_transfers_completed[5m]) == 0` together. Drain loop is producing fragments but the governor is not flushing them.
- **Stalled pipeline (non-transient error).** `rabbitmq_stream_s3_upload_stalled_offset > 0`, or `rate(rabbitmq_stream_s3_nontransient_transfer_retries[5m]) > 0`. A fragment is failing with a confirmed-fatal error (for example a persistent checksum mismatch or an unexpected 4xx) and the pipeline is stuck at that offset, retrying with a backoff. Inspect the accompanying WARNING log for the error and offset.
- **Local log ahead recoveries.** `rate(rabbitmq_stream_s3_local_log_ahead_recoveries[1h]) > 0` for any stream. Indicates local retention is racing ahead of uploads. See [failure-modes.md](./failure-modes.md).
- **Khepri conflicts.** `rate(rabbitmq_stream_s3_put_conflicts[5m]) > 0` matches `rabbitmq_stream_s3_persist_conflicts` above and surfaces the same problem from the metadata store side.
- **S3 errors.** `rate(rabbitmq_stream_s3_response_500[5m]) > 0` or `rate(rabbitmq_stream_s3_response_503[5m]) > 0`. The plugin retries automatically; sustained high rates indicate an S3-side incident.
- **Inaccessible bucket.** `rabbitmq_stream_s3_bucket_accessible == 0`. The configured bucket does not exist or the credentials cannot access it. Streams keep running on local disk but nothing is tiered until this is resolved. The accompanying `ERROR` log states which of the two it is.

The pipeline gauges (`rabbitmq_stream_s3_bytes_in_assembly`, `rabbitmq_stream_s3_bytes_in_transfer`, `rabbitmq_stream_s3_bytes_in_persist`) are diagnostic rather than alerting metrics. Their absolute values depend on stream count and fragment target size, so static thresholds do not generalise across deployments. Use them after a disk capacity or transfer-failure alert fires to identify which streams contribute most and which pipeline stage is stuck.

## Capacity planning

### S3 request rates

S3 supports at least 3,500 PUT/POST/DELETE and 5,500 GET requests per second per partitioned prefix and scales automatically under sustained load. Each fragment is one PUT, so even very high stream throughput produces few PUTs per second. The realistic concern is GETs from many consumers reading old data on the same stream simultaneously. S3's automatic scaling handles sustained load but a sudden burst on a previously idle stream may see brief throttling.

Each remote reader issues fixed-size range GETs (`prefetch_request_size`, 4 MiB) and runs several of them concurrently, so a lagging consumer's request rate is bounded by that concurrency rather than by its throughput. Two settings bound it and the lower one wins: `prefetch_max_depth` (64), and what the fetch half of `prefetch_max_memory` can spend, which is half of it divided by the request size and rounds to 32 at the defaults. So the per-reader ceiling ships at 32, and lowering `prefetch_max_depth` to anything at or above 32 changes nothing. Lowering whichever binds trades a consumer's catch-up rate for a lower request rate and fewer pooled connections.

That is a ceiling rather than what a reader runs at. Concurrency is searched for from measured throughput: a reader starts at one request and the search doubles it while the rate keeps answering, so a consumer that reads a little and stops never reaches the ceiling. `rabbitmq_stream_s3_remote_reader_inflight_target` is where a reader's current target can be read, and budgeting from the ceiling rather than from that gauge overstates the request rate of every reader that is not saturated. Setting `prefetch_auto_tune = false` pins every reader at `prefetch_inflight_initial` instead.

### Remote reader memory

A remote reader may hold up to `prefetch_max_memory`, 256 MiB at the default. Half of it is what fetching may commit and the other half is the buffer's, and fetching does not consult the buffer, so the worst case is a full fetch ceiling on top of a buffer holding as much. Budget that per consumer reading the remote tier rather than per stream. A consumer served by local disk has no remote reader at all, and one that catches up to the local tier stops using the one it had.

`rabbitmq_stream_s3_remote_reader_buffered_bytes` and `rabbitmq_stream_s3_remote_reader_committed_bytes` sum to what a node's readers hold now, against `rabbitmq_stream_s3_remote_reader_memory_ceiling_bytes` for what they are allowed to hold. A reader sitting at that ceiling is one whose consumer is behind rather than one that is misconfigured; lowering `prefetch_max_memory` trades those consumers' catch-up rate for the memory.

### Local disk and page cache

Osiris does not flush writes to disk. Recently-written data is served from page cache. The upload path reads bytes the writer just wrote, which is almost always page-cache-hot. The practical bottleneck is memory pressure, not disk throughput. Under memory pressure the OS evicts dirty pages and both the write path and the upload path slow down.

[Linux Pressure Stall Information (PSI)](https://docs.kernel.org/accounting/psi.html) for memory is the right signal here. `/proc/pressure/memory` reports when processes are stalling because the kernel is under memory pressure.

- `some > 0`: at least one task is stalling on memory; page cache is being evicted; upload and read latency may increase.
- `full > 0`: all tasks are stalling; severe degradation.

PSI is more actionable than "free memory" (which is always near zero on a healthy Linux system because the kernel uses available memory for page cache). PSI only fires when there is actual contention.

When PSI signals memory pressure, investigate what is consuming memory (BEAM heap, ETS, other processes), increase instance memory, or reduce streams per node.

### Local retention and segment size

Retention always keeps at least one segment locally. Operators who want more data kept locally should increase the segment size (via policy or `x-args`), not max-bytes. A larger segment retains more data before the plugin's `{'fun', ...}` retention spec can reclaim it.

Aggressive local eviction also enables fast replica addition: when local data is minimal, adding a new replica only requires replicating the recent window (roughly one segment) rather than the full stream history. The new replica can serve old reads from S3 immediately.

## Investigating disk pressure

Local disk filling up is the outer signal that something is wrong in tiered storage. The disk capacity alert fires from infrastructure monitoring, not from this plugin. Once it fires, the operator needs to answer "why is disk filling up?" within minutes. This section walks through the answer.

### The shape of the problem

Local disk holds three kinds of bytes for tiered streams:

1. Bytes the writer has produced but the replica reader has not yet drained.
2. Bytes drained but not yet safely in S3 plus a manifest update. These are "in flight" through the upload pipeline.
3. Bytes that exist in both tiers, uploaded and persisted, awaiting local retention.

Categories 1 and 2 are at risk if the disk fills further or the cluster fails before the bytes reach S3. Category 3 is safely uploaded data that local retention will reclaim shortly.

Healthy operation keeps category 3 small because retention runs frequently. Categories 1 and 2 are also small because the pipeline keeps up with the write rate. When disk fills up, almost always the cause is categories 1 or 2 growing.

### The metric set

Per stream:

- `rabbitmq_stream_s3_bytes_drained_total` counter: cumulative bytes the replica reader has consumed from osiris.
- `rabbitmq_stream_s3_bytes_persisted_total` counter: cumulative bytes whose fragment manifest update has succeeded.
- `rabbitmq_stream_s3_bytes_in_assembly` gauge: bytes drained but not yet cut into a fragment.
- `rabbitmq_stream_s3_bytes_in_transfer` gauge: bytes in fragments waiting at the governor or being uploaded to S3.
- `rabbitmq_stream_s3_bytes_in_persist` gauge: bytes whose fragments are uploaded but whose manifest update has not yet succeeded.

Same metric names also appear with no `queue` label on `/metrics`, summed across streams (gauges) or maintained as node-level cumulative shadows (counters).

The total bytes in pipeline at any moment equals `rabbitmq_stream_s3_bytes_in_assembly + rabbitmq_stream_s3_bytes_in_transfer + rabbitmq_stream_s3_bytes_in_persist`. These are the bytes on this node that S3 does not yet have a confirmed copy of.

### Investigation walkthrough

Step 1: identify the streams contributing most. Query `topk(10, rabbitmq_stream_s3_bytes_in_assembly + rabbitmq_stream_s3_bytes_in_transfer + rabbitmq_stream_s3_bytes_in_persist)` on `/metrics/per-object`. This ranks streams by pipeline backlog. Streams at the top are where to focus.

Step 2: identify which pipeline stage is stuck. For each of the top streams, look at the three gauges.

- `rabbitmq_stream_s3_bytes_in_assembly` elevated means chunks are being drained but fragments are not being cut. Likely causes: the replica reader process is starved or blocked, the `stream_s3.fragment_target_size` is too high relative to the stream's chunk rate, or assembly is waiting on a slow drain loop.
- `rabbitmq_stream_s3_bytes_in_transfer` elevated means fragments are sitting at the governor or in flight to S3. Cross-check `rabbitmq_stream_s3_governor_pending_submissions`, `rabbitmq_stream_s3_transfers_failed`, `rabbitmq_stream_s3_response_500`, `rabbitmq_stream_s3_response_503`, and `rabbitmq_stream_s3_request_duration_seconds` quantiles. The typical cause is S3 throttling, an S3 outage, or a too-low governor rate limit.
- `rabbitmq_stream_s3_bytes_in_persist` elevated means the upload to S3 succeeded but the manifest update did not. Cross-check `rabbitmq_stream_s3_persist_conflicts` and `rabbitmq_stream_s3_put_conflicts`. The typical cause is Khepri unavailability, partition-induced manifest contention, or a struggling leader election.

If all three gauges are small and `rate(rabbitmq_stream_s3_bytes_drained_total[5m])` is well below the writer's chunk-write rate, the replica reader is behind the writer. Unusual. Check that the replica reader process is alive and that osiris is delivering offset notifications.

If all three gauges are small and the drain rate looks healthy, retention has stopped for some reason. Check that `rabbitmq_stream_s3_local_tier_retention_evaluations` is incrementing on the affected streams.

### Why pipeline gauges are the right diagnostic

The alertable signal is disk capacity, observed externally. The plugin cannot prevent the alert, only explain it. The pipeline gauges decompose the explanation by attributing each backlogged byte to a specific stage of the upload path. Each stage has a distinct failure mode and a distinct mitigation, which is what the operator on call needs.

A single `rabbitmq_stream_s3_archival_lag_bytes` metric would not give this decomposition. Knowing "this stream has X bytes behind" does not tell you whether X is sitting in S3 retries, manifest contention, or normal drain latency. The three-stage decomposition pinpoints the failure within seconds.

## Debugging

### Finding what deleted an object

Every deletion request names its trigger: `retention`, `old_root`, `root_expiry`, `truncation`, `reset`, `abandoned`, `gc` or `stream_deletion`. The reaper logs each request with the stream, the trigger, the number of keys and the first and last key:

```
Deleting 3 objects of stream __my-stream_1745252105682952932 (retention): rabbitmq/stream/.../data/00000000000000000000.1a2b3c4d.fragment to rabbitmq/stream/.../data/00000000000000001200.5e6f7a8b.fragment
```

Requests for `old_root` and `gc` are logged at debug level, because a busy stream replaces its root at every commit and GC logs each object it deletes with its reason already. The `objects_delete_requested_<trigger>` counters count the keys per trigger. A key that the log does not account for was deleted by something other than the plugin; S3 server access logs and CloudTrail data events record the caller.

### CLI commands

The plugin adds commands to `rabbitmq-streams` for debugging the upload pipeline.

#### Stream S3 status

Shows the current state of the tiered storage replica reader for a stream: manifest offsets, pipeline state, assembly progress, and whether persist/rebalance/retention operations are in flight.

```bash
rabbitmq-streams stream_s3_status my-stream --vhost /
# Status of tiered storage for stream my-stream in vhost / ...
#
# Remote tier bucket
#
# Accessible: yes
#
# Stream
#
# Stream ID: __my-stream_1781016420026141262
# Node: rabbit@host
# Log next offset: 1,421,556
#
# Remote tier
#
# First offset: 0
# Next offset: 1,317,635
# Persisted next offset: 1,317,635
# Total size: 1.25 GiB (1,339,723,340 bytes)
#
# Upload pipeline
#
# Transfers in flight: 1
# Completed transfers awaiting ordering: 0
# Transfer deadlines armed: 1
# Edits since last persist: 4
# Edits in current persist: 0
# Last persist: 3s ago
# Persist in flight: no
# Rebalance in flight: no
# Retention in flight: no
# Consumers awaiting offset: 0
#
# Current fragment (assembly)
#
# Fragment target size: 64.00 MiB (67,108,864 bytes)
# First offset: 1,310,974
# Next offset: 1,421,556
# Payload size: 36.28 MiB (38,043,104 bytes)
# On-disk size: 36.29 MiB (38,050,000 bytes)
# Chunks: 6,661
# Cut: no
```

The report is grouped into five sections.

**Remote tier bucket** reports whether the node can reach the configured S3 bucket.

- `Accessible`: `yes` when the node last reached the bucket, `no (does not exist)` or `no (access denied)` when a probe failed with a known reason (any other failure is shown verbatim), and `unknown` before the node has probed the bucket.

**Stream** identifies the stream and where this report comes from.

- `Stream ID`: the plugin's internal id for the stream.
- `Node`: the node whose replica reader answered. The command resolves the reader on any cluster node, so this names the node the rest of the report describes.
- `Log next offset`: the next offset the local log will write, that is, the current tail of the stream.

**Remote tier** describes the committed manifest, the index of data already in S3.

- `First offset` and `Next offset`: the offset range covered by the remote tier. `Next offset` is one past the last uploaded offset.
- `Persisted next offset`: the `Next offset` of the last manifest that was durably persisted. It lags `Next offset` while a persist is in flight.
- `Total size`: total bytes stored in the remote tier.

**Upload pipeline** shows in-flight work moving local data to the remote tier.

- `Transfers in flight`: fragments currently uploading to S3.
- `Completed transfers awaiting ordering`: fragments that finished uploading out of cut order, held until the earlier fragments complete so the manifest is updated in order.
- `Transfer deadlines armed`: in-flight transfers with a timeout watchdog armed.
- `Edits since last persist`: manifest edits accumulated since the last durable persist.
- `Edits in current persist`: edits included in the persist currently in flight.
- `Last persist`: time since the last durable manifest persist, computed on the reader's node.
- `Persist in flight`, `Rebalance in flight`, `Retention in flight`: whether each background operation is currently running.
- `Consumers awaiting offset`: consumers blocked waiting for an offset to become available.

**Current fragment (assembly)** describes the fragment currently being assembled from local chunks.

- `Fragment target size`: the size at which the in-progress fragment is cut and uploaded.
- `First offset` and `Next offset`: the offset range of the chunks accumulated so far.
- `Payload size`: uncompressed payload bytes accumulated. This drives the cut decision against the target size.
- `On-disk size`: on-disk bytes accumulated.
- `Chunks`: number of chunks accumulated.
- `Cut`: whether the fragment has reached the cut threshold (or been force-cut) and is pending upload.

A section reads `(not initialized)` before the reader has resolved the manifest (Remote tier and Upload pipeline) or opened the local log and started an assembly (Current fragment).

#### Evaluate local retention

Triggers the local retention job for a stream. Useful to determine whether retention is correctly reclaiming segments after upload. Local retention is node-local: it acts on the local segments of the node the command runs on, so target the node whose disk you want reclaimed with `--node`.

```bash
rabbitmq-streams evaluate_local_retention my-stream --vhost /
```

#### Evaluate remote retention

Triggers the remote retention job for a stream. Useful when the retention policy has changed and you want immediate effect, or to verify that remote retention is not stuck.

```bash
rabbitmq-streams evaluate_remote_retention my-stream --vhost /
```

#### Force fragment cut

Forces the current in-progress fragment to cut and upload immediately, regardless of whether it has reached the target size. Useful to verify that the upload pipeline works end-to-end without waiting for data to accumulate.

```bash
rabbitmq-streams force_fragment_cut my-stream --vhost /
```

#### Garbage collection

Identifies (and optionally deletes) dangling S3 objects that are not referenced by any manifest. Defaults to `dry_run` mode which reports orphans without deleting them. Pass `--mode delete` to actually remove the objects.

```bash
rabbitmq-streams stream_s3_gc
rabbitmq-streams stream_s3_gc --formatter json
rabbitmq-streams stream_s3_gc --mode delete
```

Pass a stream name to restrict GC to a single stream, which lists only that stream's S3 prefix instead of sweeping every stream:

```bash
rabbitmq-streams stream_s3_gc my-stream --vhost /
rabbitmq-streams stream_s3_gc my-stream --mode delete
```

See [Garbage collection](#garbage-collection) below for the mechanism and safety guarantees.

#### Verify a stream's remote tier

Checks that every object the stream's current manifest references is in the remote tier. It walks the tree of the committed root, lists the stream's prefix, and reports the referenced objects that are missing and the objects the root does not reference. It reads S3 and Khepri directly and changes nothing, so it does not rely on the plugin's own state.

```bash
rabbitmq-streams stream_s3_verify my-stream --vhost /
# Root at revision 1042 (epoch 3) covering [0, 52000): 412 objects referenced, 415 listed
# unreferenced: rabbitmq/stream/.../data/00000000000000052000.1a2b3c4d.fragment
# 0 missing, 1 not referenced by the current root
```

The command exits with an error when an object is missing, which means its data is lost. Fragments below the manifest's first offset are not checked, because retention deletes them while a group that holds them can still be referenced. An unreferenced object is not an error: it can be an upload that the next commit will reference, an object a kept root references when a grace period is set, or an orphan that GC reclaims. A commit during the check can delete objects the earlier root referenced, so the check reads the current root again after the listing, and starts over when it changed.

#### Manifest history

With a grace period set (see [Manifest history](#manifest-history)), these commands read the kept roots straight from the remote tier and change nothing. Roots a deposed writer uploaded and never committed are listed too, and marked as not committed.

```bash
# The most recent kept roots, oldest first, with their revision, epoch,
# commit time, parent, first entry, next offset and history bound.
rabbitmq-streams stream_s3_history my-stream --vhost / --limit 20

# The root that was current at a time, or at a revision, with its epoch
# history, history and root entries. Without either, the current root.
# A commit time is the clock of the node that committed the root, so --at is
# approximate around a change of writer.
rabbitmq-streams stream_s3_inspect my-stream --at 2026-12-08T14:00:00Z
rabbitmq-streams stream_s3_inspect my-stream --revision 1042

# What changed in the root between two revisions: header fields, and the
# root entries removed and added. Groups are compared by identity and not
# expanded.
rabbitmq-streams stream_s3_diff my-stream 1042 1050
```

An old root can reference fragments that retention has already deleted, because fragments are not kept for the grace period.

### Inspect a replica reader

```erlang
%% On the writer node for a stream:
StreamId = <<"__stream-01_1745252105682952932">>,
Pid = rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
sys:get_state(Pid).
```

`format_status` returns the public-safe view: stream id, fragment target, manifest next offset, log next offset, and the in-progress assembly state.

### Inspect counters from a node-local shell

```erlang
%% Per-node counter sets:
seshat:counters(rabbitmq_stream_s3, rabbitmq_stream_s3_governor).
seshat:counters(rabbitmq_stream_s3, rabbitmq_stream_s3_reaper).

%% All metrics with labels:
seshat:format(rabbitmq_stream_s3, #{labels => as_map}).
```

### Find the writer node for a stream

```erlang
{ok, Q} = rabbit_amqqueue:lookup(rabbit_misc:r(<<"/">>, queue, <<"my-stream">>)),
maps:get(leader_node, amqqueue:get_type_state(Q)).
```

### Trace a slow upload

If `rabbitmq_stream_s3_transfers_in_flight` is non-zero on a stream and `rabbitmq_stream_s3_transfers_completed` is not advancing:

1. Check `rabbitmq_stream_s3_governor_pending_submissions` on the writer node. Non-zero indicates token-bucket starvation.
2. Check `rabbitmq_stream_s3_active_requests` and `rabbitmq_stream_s3_request_duration_seconds` histograms. Long-tailed write durations indicate S3-side latency.
3. Check `rabbitmq_stream_s3_response_503` rate. Sustained 503s indicate throttling.

### Correlate per-stream metrics

Per-stream metrics live behind `/metrics/per-object`. Scrape this endpoint for diagnostics, not for routine monitoring.

```bash
curl http://node:15692/metrics/per-object | grep 'queue="my-stream"'
```

## Garbage collection

Objects in S3 can become orphaned (not referenced by any manifest) in several scenarios: a deposed writer uploads a fragment but loses the Khepri race, a manifest persist fails or the process crashes before completion, retention deletes entries from the manifest but the corresponding object deletion does not complete, or a stream is deleted (or its Khepri metadata is wiped) and its objects outlive the metadata that referenced them.

The GC mechanism identifies these orphans by listing S3 objects and comparing their keys against current authoritative state. It is invoked on demand via the CLI, and can also run automatically on an interval (see [Automatic garbage collection](#automatic-garbage-collection)).

### Safety guarantee: monotonicity

For an object whose stream is still in the committed lookup, correctness rests on a structural property: the values used as barriers (`first_offset`, `epoch`) only ever increase. This makes false positives (deleting a live object) structurally impossible, regardless of timing or consistency:

- `first_offset` advances monotonically as retention removes data from the front of the manifest. An object whose offset is below first_offset was already removed by retention. It can never become live again.
- `epoch` advances monotonically with each new writer. A manifest root whose epoch is below the current epoch belongs to a deposed writer. The new writer's manifest is authoritative and the old root can never become active again.

Eventually-consistent reads (from Khepri or the manifest replica ETS cache) can only return stale values that are lower than or equal to the true current value. A stale barrier is more conservative: it classifies fewer objects as garbage. The GC may miss orphans on a given run (false negatives) but can never delete live objects (false positives).

### Safety guarantee: the anchor

Monotonicity covers objects whose stream is still in the committed lookup. An object whose stream is absent from the lookup (a deleted stream, a stream that never committed a manifest, or one missing a local manifest replica) has no offset or epoch barrier to classify it against. These are resolved against the per-stream anchor instead.

Before the first remote-tier fragment is uploaded, the replica reader writes an anchor node in Khepri, kept alive by a `keep_while` condition on the stream queue. Two properties make it a correct-by-construction signal:

- Anchor-before-fragment ordering: no S3 object can exist under a stream's prefix unless that stream's anchor committed first. An object under a prefix with no anchor is therefore junk.
- Atomic removal: the `keep_while` removes the anchor in the same transaction that deletes the queue, so the "stream deleted" signal is permanent and cannot be lost to a crash.

An object whose stream is not in the lookup is reaped only when a strongly-consistent (quorum-requiring) read reports its anchor absent. A present anchor, or a read that cannot reach a quorum, fails closed and the object is skipped. The consistent read is load-bearing: a stale local read could report a live stream's anchor absent and reap it. This safety rests on ordering and consistency rather than on the monotonicity argument above, and it is what lets a deleted stream's objects be reclaimed automatically rather than by hand.

### Classifying garbage

| Object type   | Key format                                                  | Condition for "garbage"
|---            |---                                                          |---
| Fragment      | `rabbitmq/stream/<id>/data/<offset>.<uid>.fragment`         | offset < manifest first_offset, or the stream's anchor is absent
| Group         | `rabbitmq/stream/<id>/metadata/<offset>.<uid>.<kind>`       | offset < manifest first_offset, or the stream's anchor is absent
| Manifest root | `rabbitmq/stream/<id>/metadata/root.<epoch>.<uid>.manifest` | epoch < current epoch according to Khepri, or the stream's anchor is absent

A well-formed key whose stream is not in the committed lookup is classified against the per-stream anchor, described under [Safety guarantee: the anchor](#safety-guarantee-the-anchor) above: it is reaped (reason `no_anchor`) only when a strongly-consistent read confirms the anchor absent, which reclaims the objects of a deleted stream. A key whose format is unrecognised is skipped outright.

### Modes

- `dry_run` (default): lists S3 objects, classifies orphans, logs each finding at info level, returns the list. No deletions.
- `delete`: same as dry_run, but also sends each orphan's key to the reaper for batched deletion as it is discovered.

### Output

With `--formatter json`, the output is a JSON array of objects:

```json
[
  {"stream_id": "...", "key": "rabbitmq/stream/.../00000000000000000042.abcd1234.fragment", "reason": "below_first_offset"},
  {"stream_id": "...", "key": "rabbitmq/stream/.../metadata/root.00000000000000000041.1.deadbeef.manifest", "reason": "stale_epoch"},
  {"stream_id": "...", "key": "rabbitmq/stream/.../00000000000000000042.abcd1234.fragment", "reason": "no_anchor"}
]
```

Without `--formatter json`, the output is tab-separated with a summary line.

## Cost considerations

Tiered storage trades local disk for remote object storage. The primary cost factor is how long data is retained in S3. Read-heavy workloads against old data generate additional GET request traffic. Publishing throughput determines how frequently data is uploaded.

For pricing estimates, use the official [AWS S3 pricing calculator](https://calculator.aws/) with the relevant region and access pattern. The plugin does not expose cost-estimation tooling.
