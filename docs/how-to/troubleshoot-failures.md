# How to diagnose request-reply timeouts, rejections, and offset issues

Resolve common failures observed when running `gatling-kafka-plugin` load tests.

## Scenario refuses to start with missing `bootstrap.servers`

**Symptom**: `IllegalArgumentException: Request-reply requires consumer settings with a 'bootstrap.servers' entry` during scenario materialization.

**Fix**:
- If the scenario uses `.requestReply`, add `.consumeSettings("bootstrap.servers" -> "...")` to the protocol.
- If the protocol is intentionally produce-only (`kafka.properties(...)`) and you have multiple scenarios in `setUp`, attach the produce-only protocol only to produce-only scenarios rather than at the `setUp` level alongside a request-reply scenario.
- If your `before {}` hook starts containers or external resources, wrap cleanup in `try`/`catch`, because scenario materialization failure prevents `after {}` from running.

## Requests report under `[rejected: ...]`

**Symptom**: Reports show `<name> [rejected: no correlation id]`, `<name> [rejected: no reply channel]`, or `<name> [rejected: not delivered]`, and `details("<name>").failedRequests` does not count them.

**Fix**:
- **`[rejected: no correlation id]`**: Under the default key matcher, provide a non-null key on every request, or switch the protocol to `.matchByValue` / `.matchByMessage(...)`. With `.matchByMessage`, ensure the extractor does not throw and returns a unique non-null `Array[Byte]` per request.
- **`[rejected: no reply channel]`**: Verify the reply topic exists or can be auto-created, consumer ACLs allow subscribing, and `.timeout(...)` is longer than initial consumer-group rebalance and partition assignment.
- **`[rejected: not delivered]`**: Check broker reachability, topic permissions, and producer `acks`/`delivery.timeout.ms`.
- If you assert on rejection counts in Gatling assertions, target `details("<name> [rejected: ...]")` or `global.failedRequests`.

## First requests time out or replies are skipped on subsequent runs

**Symptom**: Initial requests on a reply topic fail with `Timed out waiting for consumer assignment to topic ...` or `Reply timeout after ... ms`, or replies are missed when reusing a `group.id`.

**Fix**:
- Increase `.timeout(...)` so it exceeds initial consumer group rebalance (`group.initial.rebalance.delay.ms`, 3000 ms by default on brokers) plus service round-trip latency.
- For isolated runs, omit `group.id` so the plugin generates a fresh `gatling-kafka-test-<uuid>` per run.
- If you fix `group.id`, explicitly configure `enable.auto.commit` and `auto.offset.reset` instead of relying on defaults, because Kafka resumes committed offsets when a group already has them.

## Reply timeout says replies arrived that could not be correlated

**Symptom**: `Reply timeout after ... ms. Replies also arrived on this reply topic that <Matcher> could not read a correlation id from...`

**Fix**:
- If you use `.matchByValue` and the target service can respond with tombstones (`value == null`), switch correlation to the record key (default) or a header via `.matchByMessage(...)` that the service echoes onto replies.
- If you already use `.matchByMessage(...)`, confirm the service preserves the expected header or field on every reply.

## Requests with Avro are not sent and Errors says the subject is not found

**Symptom**: The report's Errors section shows `SerializationException: Error retrieving Avro schema... (caused by RestClientException: Subject '<topic>-key' not found.; error code: 40401)`. The requests are missing from the request table, and `failedRequests` does not count them.

**Fix**:
- Register the schema under the subject the error names: `<topic>-key` for a key, `<topic>-value` for a value. The commands are in [How to test Kafka topics with Avro and Confluent Schema Registry](use-avro-and-schema-registry.md#register-the-schemas).
- If the error says `Schema not found; error code: 40403`, the subject exists but holds another schema. Register the version the simulation sends; for a generated class, [exactly its class schema](use-avro-and-schema-registry.md#register-the-schemas).
- If it started after an upgrade to `2.3.0` and names `<topic>-key`, the key's schema is registered under `<topic>-value` only. See [Migration Guide Reference](../reference/migration.md#schema-of-an-avro-key-is-looked-up-under-topic-key).
- To make a run fail when requests are not sent, assert the number of requests, for example `details("<name>").allRequests.count.is(1000L)`.

## A generated class fails with `This class is not trusted`

**Symptom**: `SecurityException: Forbidden <class>! This class is not trusted to be included in Avro schemas`.

**Fix**: Name the package of the class in `org.apache.avro.SERIALIZABLE_PACKAGES`, as in [Trust your generated classes](use-avro-and-schema-registry.md#trust-your-generated-classes).

## `NoClassDefFoundError` when sending or checking Avro

**Symptom**: Compilation succeeds, but the simulation fails at runtime with `NoClassDefFoundError: io/confluent/kafka/streams/serdes/avro/GenericAvroSerde` (or `KafkaAvroSerializer`).

**Fix**: Add the Confluent repository and `io.confluent:kafka-avro-serializer` / `io.confluent:kafka-streams-avro-serde` dependencies (excluding `org.apache.kafka:kafka-clients`) as described in [How to install gatling-kafka-plugin](install-plugin.md#optional-add-confluent-schema-registry-artifacts).

## `Match id reused while a request was still in flight`

**Symptom**: A request fails with `Match id reused while a request was still in flight on it`.

**Fix**: Ensure every concurrent in-flight request produces a distinct correlation id (for example, feed a unique key or header per request instead of reusing a constant key across virtual users).
