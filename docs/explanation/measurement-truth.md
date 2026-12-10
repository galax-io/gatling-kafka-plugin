# About measurement truth and failure reporting

Why `gatling-kafka-plugin` starts the reply clock at producer handoff, isolates pre-broker rejections under `[rejected: ...]`, embeds exception types in failure messages, and refuses misconfigured request-reply runs up front.

## Why latency starts at producer handoff

Older releases started the request-reply timer inside the producer's acknowledgement callback. That excluded the produce leg—serialization handoff, batching, and broker `acks` round trip—from every reported latency sample, making Kafka simulations appear faster than the virtual user actually experienced.

Starting the clock when `KafkaRequestReplyAction` hands the record to `KafkaSender` (after reply-channel acquisition completes) aligns the plugin with Gatling's other protocols: the measured duration reflects the full request-reply wait from send to correlated reply, while still excluding one-time consumer-group subscription and rebalance overhead on the first request to a reply topic.

## Why pre-broker rejections use derived request names

Gatling computes a request's response-time percentiles from every sample logged under that request name—failures as well as successes—and its assertion API provides no successful-only scope for `responseTime`. When a request fails before reaching the broker, its timing does not measure the system under test:

- A missing correlation id fails in microseconds, artificially pulling percentiles down.
- A reply-channel acquisition timeout or a Kafka `delivery.timeout.ms` outage (two minutes by default) logs a multi-second or two-minute failure, severely inflating tail latencies (`p95`, `p99`) even though the target service never saw the record.

Because Gatling OSS discards the response-code slot before writing `simulation.log` and HTML reports, the request name is the only attribute available to the plugin that separates non-broker rejections from measured requests. Relocating rejections to `<name> [rejected: no correlation id]`, `<name> [rejected: no reply channel]`, and `<name> [rejected: not delivered]`—and skipping `session.logGroupRequestTimings` for action-side rejections (`no correlation id`, `no reply channel`)—keeps per-request (and, for action-side rejections, group) latency distributions clean while preserving failure visibility in `global.failedRequests` and dedicated rejection assertions.

Note that Gatling's `global.responseTime` aggregates all samples regardless of request name, so latency assertions should always target `details("<requestName>").responseTime` or `details("<group>").responseTime`.

## Why exception types live inside failure messages

In Gatling OSS, `StatsEngine.logResponse` accepts a `responseCode` parameter alongside the error message, but its file serializer persists only groups, request name, timestamps, status, and message; the console histogram and HTML error table also key strictly on the message text. Any error category placed in `responseCode` was silently dropped before reaching any report.

Formatting exceptions through `KafkaRequestFailureMessages.failureCause` (`<ExceptionType>: <message> (caused by <CauseType>: <causeMessage>)`) ensures that a broker timeout, a SASL authentication failure, and an ACL rejection appear as distinct rows in Gatling's error summary instead of collapsing into one generic consumer or send error. The older `SendFailed.errorType` field is retained only as a deprecated binary-compatibility stub on the `2.x` line.

## Why missing consumer `bootstrap.servers` fails before the run starts

A request-reply scenario whose protocol has no `bootstrap.servers` in its consumer settings can never receive a reply. Failing each request at runtime produced thousands of zero-millisecond KOs for a static configuration error that no virtual user could ever recover from.

Checking `components.trackersPool` during `KafkaRequestReplyAction` initialization (when Gatling materializes scenarios) stops misconfigured simulations immediately while leaving produce-only scenarios (`kafka.properties(...)`) unaffected. Because Gatling executes `before {}` hooks before scenario materialization and skips `after {}` if materialization throws, simulations that allocate external containers in `before {}` should guard cleanup explicitly.

## Why uncorrelatable replies qualify timeouts without a count

When a service replies with a tombstone (`value == null`) while the simulation uses `.matchByValue`, the reply arrives on Kafka, yields `null` from `KafkaValueMatcher`, and cannot be matched to any pending request. Without additional context, the resulting `Reply timeout after N ms` looks identical to an unresponsive service.

Setting a boolean flag (`sawUncorrelatableReply`) on `KafkaMessageTracker` allows subsequent timeouts on that channel to mention that uncorrelatable replies arrived on the reply topic and suggest remediation derived from the active matcher. The message intentionally omits the exact count of uncorrelatable replies because Gatling groups its error table by exact message text—including a changing counter would split one error row into hundreds of single-count rows. The running count is written to the `WARN` log instead.

For steps to act on these signals, see [How to diagnose request-reply timeouts, rejections, and offset issues](../how-to/troubleshoot-failures.md).
