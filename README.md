# hirsel.ai/kafka

Single-host Kafka v2 wire-protocol client with Apache Avro 1.12 binary codec, schema evolution, Parsing Canonical Form, CRC-64-AVRO Rabin fingerprints, and Confluent Schema Registry framing.

Depends on `std@1`, `hirsel.ai/snappy@1`, and `hirsel.ai/lz4@1`.

## Modules

- `avro` ([avro_schema.hirsel](avro_schema.hirsel), [avro_codec.hirsel](avro_codec.hirsel)): Apache Avro 1.12 schema parser, Parsing Canonical Form (`canonical_form`), Rabin fingerprint (`fingerprint_rabin` via `std.crc64avro.fingerprint`), binary encoder/decoder with full writer-to-reader schema evolution (field reordering, dropped fields, defaulted fields, aliases, numeric/string-bytes promotions, enum defaults, union resolution, recursive `Named` references), and Confluent Schema Registry `0x00 + u32be` wire framing.
- `registry` ([registry.hirsel](registry.hirsel)): Confluent Schema Registry wire framing and JSON response/request codecs for schema-by-id, latest version lookup, and schema registration.
- `wire` ([wire.hirsel](wire.hirsel), [compress.hirsel](compress.hirsel), [scram.hirsel](scram.hirsel)): Kafka RecordBatch v2 codec (Castagnoli CRC-32C over `attributes..end`, zigzag record varints vs flexible compact unsigned varints, null-vs-empty preservation for keys/tombstones/headers), all 5 compression codecs (`None`, `Gzip`, Xerial/raw `Snappy`, LZ4 Frame `0x184D2204` with xxHash32, `Zstd`), Kafka RPC frames (`ApiVersions`, `SaslHandshake`, `SaslAuthenticate`, `Metadata`, `InitProducerId`, `Produce`, `Fetch`, `ListOffsets`, `FindCoordinator`, `OffsetCommit`, `OffsetFetch`), and SASL PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512 with sealed `Secret[Bytes]` PBKDF2-HMAC and constant-time server-signature verification.
- `kafka` ([kafka.hirsel](kafka.hirsel)): Single-host client with TCP/TLS transport, `ApiVersions` negotiation (including v3 -> v0 downgrade on `UNSUPPORTED_VERSION` 35), SASL authentication, metadata refresh on `NOT_LEADER_OR_FOLLOWER` (6), idempotent producer (`InitProducerId`, exact `(producer_id, producer_epoch, base_sequence)` replay across network drops, explicit surfacing of `OUT_OF_ORDER_SEQUENCE_NUMBER` 45 and `UNKNOWN_PRODUCER_ID` 59), caller-selected partition `produce`/`fetch`/`list_offsets`, and group-membership-free `commit_offset`/`fetch_offset` (`generation_id = -1`, `member_id = ""`).

## Memory Retention

`Client` reuses four byte scratch buffers (`tx_buf`, `rx_buf`, `batch_buf`, `scratch_raw`) across `produce` and `fetch` calls. Any buffer whose capacity exceeds 2 MiB after an outlier request or response is released immediately when the call returns, so steady-state retained buffer capacity is at most 8 MiB (plus up to ~66 KiB for LZ4 block scratch on first LZ4 produce, and lazily allocated reusable Zstd encoder/decoder state on first Zstd produce/fetch — ~1.2 MiB encoder and ~1.8 MiB decoder).

## Scope Boundaries

- Single-host client with caller-selected partitions only; consumer-group membership (`JoinGroup`/`SyncGroup`/`Heartbeat`/`LeaveGroup`), multi-host fleet orchestration, Kafka Streams/ksqlDB, legacy v0/v1 MessageSet, Kerberos/GSSAPI, and transactions are out of scope.

## License

MIT. See [LICENSE](LICENSE) and [NOTICES.md](NOTICES.md).
