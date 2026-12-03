# Operational event contract

The logistics and memberships source owners publish full revisions of business entities. Finance owns invoice, payment, allocation and adjustment semantics. The event ID deduplicates delivery. The tuple of source system, entity type, entity ID and positive revision identifies a specific business state. Current state selects the highest revision per identity, including deletion markers. A conflicting payload at the same revision requires investigation.

| Field | Contract |
|---|---|
| `event_id`, `event_type` | Stable delivery identity and `<entity_type>.<op>` |
| `source_system`, `entity_type`, `entity_id` | Domain-qualified source, documented entity kind, synthetic natural key |
| `schema_version`, `entity_version` | Positive integers. Schema version selects the reader. Entity version orders revisions of one business record. |
| `event_time`, `ingested_at` | Effective business instant and the observation time at the upstream integration boundary, both UTC. Fixture timestamps are synthetic. Kafka offsets, Kafka timestamp, and actual process timings are distinct. |
| `correlation_id`, `op`, `payload` | Source trail, `upsert` or `delete`, complete typed fields or an empty object on deletion |
| `provenance` | Optional transport metadata on bridged events. PostgreSQL WAL LSN, transaction ID, source topic, partition, offset and CDC operation remain available for investigation. |

The executable field catalog, foreign-key relationships, nullable fields and accepted values live in [events.py](events.py). Integer monetary fields use USD cents. A credit adjustment is signed, and a positive allocation reduces receivables. A shipment delivery meets the promise when it occurs at or before the promised instant. Membership monthly price represents a contractual recurring amount. Billing events record individual charges. Membership history uses `effective_at` for business attribution. A higher version with the same effective instant corrects the earlier observation.

Integers fit signed 64-bit storage. Location capacity is nonnegative. Timestamps carry UTC calendar dates, hours, minutes, seconds and up to six fractional digits. Text must be valid UTF-8 without NUL. Identifiers and foreign keys exclude trailing ASCII spaces so their equality is consistent across engines. Envelope limits are 256 UTF-8 bytes for event, entity and correlation IDs, 128 for source system and event type, and 64 for entity type. References use the entity ID limit. Compact UTF-8 JSON payloads fit 65,535 bytes. Source extensions use a versioned contract or transport provenance. File intake preserves the original bytes for diagnosis.

Schema version 2 permits an optional, enumerated shipment service level. Strict payload validation rejects unknown fields in version 1. New required fields, renames, incompatible types, unit changes, or changes in business meaning require a new contract and consumer migration. The CDC probe exercises Schema Registry against compatible and incompatible Avro reader changes. The Python contract tests separately enforce currency, state, timestamp, lifecycle and monetary rules.

Kafka Connect publishes Avro rows per PostgreSQL table. The canonical bridge publishes UTF-8 JSON on `p7.events` using the entity type and key. Three partitions allow up to three active consumers of this topic in a group. Per-key order is bounded by the source partition. There is no total cross-topic transaction order. Downstream multi-entity reconciliation must precede financial publication. A second delivery after a lost acknowledgment is possible. Revisions and stable event IDs protect logical state on replay.
