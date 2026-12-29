# Notices

This package implements the Apache Kafka wire protocol (v2 RecordBatch and RPCs),
the Apache Avro 1.12 binary encoding and Parsing Canonical Form specification,
Confluent Schema Registry wire framing, LZ4 Frame framing, Xerial Snappy framing,
and RFC 5802 / RFC 7677 SCRAM-SHA-256 / SCRAM-SHA-512 authentication in pure Hirsel.

Test vectors in `tests/` include:
- Apache Avro 1.12 Parsing Canonical Form and CRC-64-AVRO Rabin fingerprint test cases
  (Apache License 2.0, Apache Software Foundation).
- RFC 7677 SCRAM-SHA-256 authentication transcript test vector (IETF).
