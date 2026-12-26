# About request-reply lifecycle and correlation

Why request-reply registers before sending, resolves fetch positions before reporting ready, treats `null` as distinct from empty arrays, and sweeps idle channels after a grace period.

## Why the plugin moved from Kafka Streams to a shared `KafkaConsumer`

Earlier versions of the plugin tracked replies with Kafka Streams. That forced every simulation to configure Streams-specific properties such as `application.id` and `default.key.serde` / `default.value.serde`, pulled `kafka-streams-scala` into the dependency graph, and coupled simple reply listening to Streams topology startup and state management.

Moving reply tracking to a plain `KafkaConsumer` managed by the plugin's shared reply consumer removed the Streams dependency entirely and aligned configuration with standard Kafka consumer properties (`group.id`, `auto.offset.reset`, `enable.auto.commit`). One shared consumer per distinct consumer configuration also avoids spawning a dedicated consumer thread and TCP connections for every reply topic or virtual user.

## Why pending requests register before the producer sends

In an asynchronous request-reply system, sending the record first and registering the correlation id inside the producer's acknowledgement callback introduces a race condition under load. A fast responder can consume the request and publish a reply before the producer's I/O callback finishes running on the sender thread. When that happens, the shared reply consumer polls the reply, broadcasts it to `KafkaMessageTracker`, finds no pending entry, and silently drops it—causing the request to fail later with a reply timeout even though the system under test answered promptly.

`KafkaRequestReplyAction` reverses that sequence:

1. Acquire (or reuse) the reply channel and wait asynchronously for topic subscription readiness.
2. Register the pending request in `KafkaMessageTracker`.
3. Hand the record to `KafkaSender.send`.

Because registration happens before the record reaches the broker, a reply cannot exist before the tracker is watching for it. Conversely, if reply-channel acquisition fails or times out, the plugin rejects the request before sending so it never sends traffic into a channel whose answers it could not observe.

## Why topic readiness waits for fetch-position resolution

Subscribing to a topic and receiving a partition assignment in Kafka's rebalance listener is not enough to guarantee that newly produced replies will be seen. Under the plugin's `auto.offset.reset = latest` default, Kafka does not resolve a newly assigned partition's initial fetch position (`ListOffsets`) until the consumer polls or queries `position(...)`. If a request is sent the instant `onPartitionsAssigned` fires, the producer and responder can complete a round trip before the consumer resolves its `latest` offset, placing the reply *before* the resolved log-end offset and skipping it.

The shared reply consumer therefore resolves `consumer.position(tp, ...)` across every assigned partition before marking the topic ready—bounded by a single shared 10-second pass budget so wide topics do not multiply into `max.poll.interval.ms` evictions—and skips re-resolving once positions succeed until the assignment changes again. Resolving the whole assignment rather than only newly awaited topics matters because calling `subscribe(...)` with an updated topic set triggers eager re-assignment of existing partitions as well. Because each subscription change triggers a rebalance that discards in-flight fetches, queued subscribe and unsubscribe requests are applied in submission order; after a change, the next change waits for assignment (up to one second) and then allows one poll cycle to deliver records before applying.

## Why `null` correlation ids and `null` keys are never replaced with empty arrays

Treating an absent byte array (`null`) as equivalent to `Array.emptyByteArray` collapses two fundamentally different states:

- **On the wire**: Kafka's partitioner hashes an empty byte array (`murmur2(Array.emptyByteArray)`) to a constant partition, pinning every "keyless" message to a single partition and allowing writes to `cleanup.policy=compact` topics that require keys. Passing `null` preserves true keyless semantics so Kafka spreads records according to its configured partitioner and compacted topics enforce their key requirement.
- **In correlation**: an empty array is a valid correlation value. If missing keys or missing headers produced `Array.emptyByteArray`, every uncorrelatable request in a concurrent load test would share the same slot in `KafkaMessageTracker`'s map, causing replies to match arbitrary virtual users.

By preserving `null` and explicitly rejecting requests whose `KafkaMatcher.requestMatch` returns `null`, the plugin prevents cross-user misattribution. On the receive side, `KafkaMessageTracker` compares correlation byte arrays by content (using `java.util.Arrays.hashCode` and `java.util.Arrays.equals`) so `null` and `Array.emptyByteArray` never collide, while avoiding Base64 allocation on every message.

Additionally, each in-flight registration carries a registration token alongside its correlation id. The token is unique within the process, so it also tells apart the requests of different steps that share a reply channel. If a feeder reuses a fixed key and a late delivery failure arrives after an earlier request finished and another request took the same key, the token prevents the late failure from cancelling the wrong in-flight request. A reply carries no token: a late reply to the earlier request still goes to the request that now holds the key, so give each request its own key.

## Why idle reply channels use a grace period instead of immediate release

Releasing a reply channel immediately when its in-flight request count drops to zero works poorly for sequential scenarios: a single virtual user finishing request 1 and pausing before request 2 would tear down the tracker and trigger a Kafka consumer unsubscribe/resubscribe cycle between every iteration. On the other hand, never releasing channels leaks actors and keeps subscriptions active forever when simulations generate dynamic per-user reply topics.

`KafkaMessageTrackerPool` separates the in-flight request count from channel lifetime. Reaching zero starts an idle clock; a background sweep checks channels every second and stops a channel only after it has remained idle for the 30-second grace period, unsubscribing the topic only when no channel remains and no acquisition is in progress. Deliberately basing this grace on think-time scale rather than the protocol's reply timeout prevents short request timeouts from causing subscription churn.

## Why `matchByMessage` must be a stable value

`KafkaMessageTrackerPool` keys channels by reply topic and matcher reference identity (`eq`) on the `KafkaMatcher` instance. If a simulation defines a Scala `def` method and passes `matchByMessage(myMethod)` to multiple protocol builders sharing the same reply topic, Scala eta-expansion creates a fresh `Function1` wrapper on each call. The pool treats those as distinct matchers, creating separate trackers that each broadcast every message on the topic and can produce duplicate or confusing diagnostics. Storing the extractor in a `val` (or a single `KafkaMatcher` instance) ensures all protocols share one channel.

For configuration steps and correlation options, see [How to test request-reply flows and correlate replies](../how-to/request-reply-and-correlation.md).
