# Metadata Overhead in a Stream

How many bytes does a stream store on top of message bodies? This doc answers that for a stream of 1 billion messages. Totals use decimal units, so 1 GB = 10^9 bytes. See [`log-framing.md`](../log-framing.md) for a hexdump of a single message.

## Sources of overhead

| Source | Bytes | Paid per |
|--------|-------|----------|
| Chunk header | 48 | Chunk |
| Index record | 29 locally, 20 in a fragment | Chunk |
| Record length prefix | 4 | Message |
| Message encoding | 5 or more, see below | Message |
| Fragment header | 8 | Fragment |
| Manifest entry | 34.08 | Fragment |

The 34.08-byte manifest entry is the 34-byte entry itself plus a share of the group objects that hold it: each group adds a 49-byte header and a 34-byte parent entry per 1024 children. Bloom filters (16 bytes per chunk by default, only when messages carry filter values) and tracking trailers (see [`tracking-data-footprint.md`](./tracking-data-footprint.md)) are left out.

The per-chunk cost depends on how many messages share a chunk. Each batch processed by the Osiris writer becomes one chunk, and a batch holds at most 8192 writes. A stream with a low publish rate writes one message per chunk, while a busy stream writes hundreds or thousands.

## Message encoding

Stream protocol publishers send opaque bytes, which are stored unchanged. The official clients send AMQP 1.0, and a client that sends a bare data section (such as `stream-perf-test`) pays 5 bytes per message. A zero-length record is also accepted and pays nothing beyond the length prefix.

Every other protocol is converted with `mc_amqp` before it is written. The broker always adds an 11-byte header section, and AMQP 0-9-1 also adds `x-exchange` and `x-routing-key` message annotations. These sizes were measured with `mc:protocol_state(mc:convert(mc_amqp, Msg))`:

| Publisher | Encoding bytes per message |
|-----------|----------------------------|
| Stream protocol, bare data section | 5 |
| AMQP 1.0, bare data section | 16 |
| AMQP 1.0 with `message-id` (36 characters) and `to` | 72 |
| AMQP 0-9-1, default exchange, 1-character routing key | 54 |
| AMQP 0-9-1, `amq.topic`, 17-character routing key, 4 properties | 157 |

Add 3 bytes to each when the body is 256 bytes or more, because the data section length grows from 1 to 4 bytes.

## 1 billion messages

The table below is for a stream protocol publisher sending a bare data section, stored in the remote tier with 64 MiB fragments.

| Body size | Messages per chunk | Body    | Chunk metadata | Message metadata | Total   | Metadata share |
|-----------|--------------------|---------|----------------|------------------|---------|----------------|
| 0 B       | 1                  | 0 GB    | 68 GB          | 9 GB             | 77 GB   | 100%           |
| 0 B       | 100                | 0 GB    | 0.68 GB        | 9 GB             | 9.7 GB  | 100%           |
| 0 B       | 1000               | 0 GB    | 0.07 GB        | 9 GB             | 9.1 GB  | 100%           |
| 100 B     | 1                  | 100 GB  | 68 GB          | 9 GB             | 177 GB  | 44%            |
| 100 B     | 100                | 100 GB  | 0.68 GB        | 9 GB             | 110 GB  | 8.8%           |
| 100 B     | 1000               | 100 GB  | 0.07 GB        | 9 GB             | 109 GB  | 8.3%           |
| 1 KiB     | 1                  | 1024 GB | 68 GB          | 12 GB            | 1104 GB | 7.2%           |
| 1 KiB     | 100                | 1024 GB | 0.68 GB        | 12 GB            | 1037 GB | 1.2%           |
| 1 KiB     | 1000               | 1024 GB | 0.07 GB        | 12 GB            | 1036 GB | 1.2%           |

On local disk the index record is 29 bytes instead of 20, which adds 9 GB of chunk metadata at one message per chunk and almost nothing once chunks are full.

The publishing protocol matters as much as chunk fill. With 100-byte bodies and 100 messages per chunk:

| Publisher | Message metadata | Total | Metadata share |
|-----------|------------------|-------|----------------|
| Stream protocol, bare data section | 9 GB | 110 GB | 8.8% |
| AMQP 1.0, bare data section | 20 GB | 121 GB | 17% |
| AMQP 0-9-1, default exchange | 58 GB | 159 GB | 37% |

## Fragment size

Fragment size has no measurable effect. For 1 billion 1 KiB messages (about 1 TB), the fragment headers and manifest entries cost:

| Fragment size | Fragments | Fragment metadata |
|---------------|-----------|-------------------|
| 16 MiB | 61,754 | 2.6 MB |
| 32 MiB | 30,877 | 1.3 MB |
| 64 MiB | 15,439 | 0.65 MB |

A fragment only holds a single chunk when that chunk is as large as the fragment target or when a cut is forced with `force_fragment_cut`, because fragments are cut by size alone. If every message were cut into its own fragment, 1 billion messages would cost 42 GB of fragment metadata and 1 billion S3 objects. The S3 Infrequent Access and Glacier Instant Retrieval storage classes bill each object as at least 128 KiB, so tiny fragments cost far more there than their size suggests.

## With and without the plugin

Without the plugin, a copy of the stream is a set of segment and index files on local disk. With the plugin, a copy is a set of fragment objects plus the manifest. Fragments are verbatim copies of chunk bytes, so chunk headers and message encoding cost the same in both. The only differences are the index record, which is 9 bytes smaller per chunk in a fragment, and the 42 bytes per fragment for the fragment header and manifest entry.

For one copy of 1 billion messages, published with a bare data section and stored with 64 MiB fragments:

| Body size | Messages per chunk | Local metadata | Remote metadata | Difference |
|-----------|--------------------|----------------|-----------------|------------|
| 0 B       | 1                  | 86 GB          | 77 GB           | -10%       |
| 100 B     | 100                | 9.77 GB        | 9.68 GB         | -0.9%      |
| 1 KiB     | 1000               | 12.08 GB       | 12.07 GB        | -0.07%     |

The 9-byte saving per chunk outweighs the 42 bytes per fragment once a fragment holds five or more chunks. Smaller fragments only come from a forced cut or from chunks close to the fragment target in size, so in practice the remote copy is slightly smaller, and the saving only matters when chunks are small.

## Takeaways

- The worst case is one small message per chunk, which is normal for a stream with a low publish rate. 1 billion empty messages then cost 77 GB in the remote tier and 86 GB on local disk, mostly chunk headers and index records
- Once chunks hold about 100 messages, chunk metadata is negligible and the message encoding dominates
- AMQP 0-9-1 publishers pay about 50 bytes more per message than stream protocol publishers, because of the header and message annotations the broker adds
- Fragment size between 16 MiB and 64 MiB makes no difference to storage overhead
- A copy of the stream in the remote tier carries slightly less metadata than a local copy, up to 10% less when every chunk holds one message, and the same amount once chunks are full
