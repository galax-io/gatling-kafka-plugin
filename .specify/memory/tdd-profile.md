---
detected_at: 13c8f9d
ecosystems: [scala, shell]
default: scala
stacks:
  scala:
    cwd: .
    runner: munit
    single: null
    file: null
    suite: "sbt -batch test"
    watch: null
    coverage: "sbt -batch coverage test coverageOff coverageReport"
    mutation: null
    acceptance: null
    property: null
    approval: null
    contract: null
    test_glob: "src/test/scala/**/*Spec.scala"
    exemplar:
      unit: src/test/scala/org/galaxio/gatling/kafka/checks/KafkaMessagePreparerSpec.scala
      acceptance: src/test/scala/org/galaxio/gatling/kafka/integration/KafkaIntegrationSpec.scala
    helpers:
      - src/test/scala/io/gatling/core/stats/RecordingStatsEngine.scala
      - src/test/scala/org/galaxio/gatling/kafka/examples/ExampleCoverageCheck.scala
      - src/test/scala/org/galaxio/gatling/kafka/examples/ExampleInventory.scala
  shell:
    cwd: .
    runner: bash
    single: null
    file: "bash {file}"
    suite: "bash scripts/check-speckit_test.sh && bash .githooks/post-checkout_test.sh"
    watch: null
    coverage: null
    mutation: null
    acceptance: null
    property: null
    approval: null
    contract: null
    test_glob: "{scripts,.githooks}/*_test.sh"
    exemplar:
      unit: scripts/check-speckit_test.sh
    helpers: []
verified: [file, suite, coverage]
suite_baseline: green
suite_seconds: 150
---

# TDD Stack Profile

## Conventions to match

### Scala (`scala`)

- 18 of 19 suites use MUnit (`munit.FunSuite`), including all 8 Testcontainers Kafka specs under `src/test/scala/org/galaxio/gatling/kafka/integration/` (`TestContainerForAll` with `ConfluentKafkaContainer`); one unit suite (`KafkaRequestFailureMessagesSpec.scala`) uses ScalaTest `AnyFunSuite`. Follow `src/test/scala/org/galaxio/gatling/kafka/checks/KafkaMessagePreparerSpec.scala` for unit specs and `src/test/scala/org/galaxio/gatling/kafka/integration/KafkaIntegrationSpec.scala` for broker integration specs.
- Reuse `src/test/scala/io/gatling/core/stats/RecordingStatsEngine.scala` for asserting on emitted Gatling responses rather than creating a new `StatsEngine` stub.
- Note `build.sbt` gates `Test / test` on `checkPublishedPom` (ensuring Maven Central-resolvable runtime dependencies) and caps concurrent test suites via `Global / concurrentRestrictions += Tags.limit(Tags.Test, 2)`.
- Whenever example simulations under `examples/{scala,java,kotlin}` change, verify topic/coverage contracts with `sbt -batch "Test / runMain org.galaxio.gatling.kafka.examples.ExampleCoverageCheck"` (uses `ExampleInventory.scala`, no broker required).
- Format Scala, sbt, and Java sources with `sbt scalafmtAll scalafmtSbt javafmtAll` before committing (`mvn -f examples/java/pom.xml spotless:apply` and `(cd examples/kotlin && ./gradlew spotlessApply)` for Java/Kotlin example projects).

### Shell (`shell`)

- Shell tests live alongside their scripts as `scripts/check-speckit_test.sh` and `.githooks/post-checkout_test.sh`, running hermetically in temporary directories (`mktemp -d`).

## Notes and constraints

- `single: null` for Scala: `sbt -batch 'testOnly org.galaxio.gatling.kafka.checks.KafkaMessagePreparerSpec -- "*nonexistent_xyz_123*"'` exits `0` with `Passed: Total 0, Ignored 1`.
- `file: null` for Scala: `sbt -batch "testOnly ..."` takes Scala suite class names or wildcards, not filesystem `{file}` paths (`No tests match the patterns`). Run a whole suite by class name instead.
- Full `sbt -batch test` takes ~146 s sbt time (~150 s wall clock) because it runs 8 Testcontainers Kafka specs (98 tests total across 19 suites: 85 MUnit + 13 ScalaTest). Use the fast unit-only subset during red-green-refactor cycles (`sbt -batch "testOnly org.galaxio.gatling.kafka.KafkaLoggingSpec org.galaxio.gatling.kafka.actions.* org.galaxio.gatling.kafka.build.* org.galaxio.gatling.kafka.checks.* org.galaxio.gatling.kafka.classpath.* org.galaxio.gatling.kafka.client.*"`, observed: 69 tests in ~5 s), and run full `sbt -batch test` before committing.
- `sbt -batch coverage test coverageOff coverageReport` uses `sbt-scoverage` 2.4.4 (`project/plugins.sbt`) and generates `scoverage.xml`, `cobertura.xml`, and HTML reports (observed: stmt `64.26%`, branch `65.44%` in ~121 s wall clock).
- `acceptance: null`: CI runs `sbt "Gatling / test"` (4 Scala Gatling test simulations) and the 3 consumer example projects under `examples/{scala,java,kotlin}` against Zookeeper + Kafka + Schema Registry (`docker-compose.kafka.yml`); not run standalone without bringing up the Compose stack.
- `mutation: null`: no mutation-testing plugin is configured in `project/plugins.sbt` (ecosystem default: PIT / sbt-stryker); use deliberate-mutant spot checks during verification.
- `property: null`, `watch: null`, `approval: null`, `contract: null` (not configured/verified).
- CI notes (`ci.yml`): sbt 2 caches task results in `~/.cache/sbt`; run `sbt -batch clean test` when an uncached full run is required.
- Shell scripts (`shell`) have no per-test filter (`single: null`); run each test script with `bash {file}`.
