# gatling-kafka-plugin Constitution

## Scope

`gatling-kafka-plugin` is a published library: the Kafka protocol for Gatling
(produce-only and request-reply, with Avro helpers), released to Maven Central as
`org.galaxio:gatling-kafka-plugin_2.13`. Its users are load-test projects outside
this repository, so every principle below protects what they compile and run
against.

## Core Principles

### I. Published API Compatibility (NON-NEGOTIABLE)

The Scala DSL under `org.galaxio.gatling.kafka`, the Java facade under
`org.galaxio.gatling.kafka.javaapi`, default protocol settings, and serialized wire formats form a
published contract consumed by downstream Gatling simulations. Sonatype releases are permanent and
cannot be withdrawn.

- Changes to public signatures, observable behavior, or serialized formats MUST be proposed and
  approved before implementation. They are never a side effect of another change.
- A breaking change MUST carry a `!:` or `BREAKING CHANGE` Conventional Commit marker so it drives
  a major version, and MUST ship with a Migration Guide entry in `README.md` in the same PR.
- Deprecate before removing: a replaced entry point MUST keep compiling for at least one minor
  release, annotated as deprecated with its replacement named.
- Every published example simulation MUST be compiled and run against the current API, from a
  consumer project that depends on the published artifact — one per language, on that language's own
  build tool. Running constructs the scenario and the protocol, so it subsumes the construction check
  a gate inside this build used to attempt. A failure there is an API break to reconsider, not a
  check to relax.
- `ExampleCoverageCheck` MUST keep failing when an example has no recorded coverage, so a new example
  cannot be added without being run somewhere.

Rationale: Users pin one plugin version against one Gatling version. Silent signature or
default drift breaks load-test suites at runtime, in the environment where they are hardest to
diagnose, and the broken artifact can never be unpublished.

### II. Real Broker Over Mocks

Kafka behavior MUST be validated against a real broker — Testcontainers under `sbt test`, or the
`docker-compose.kafka.yml` stack for the Gatling simulations CI runs.

- Mocks and stubs are permitted only for units with no Kafka interaction: matchers, serializers,
  check materialization, and builder wiring.
- Consumer lifecycle, tracker-pool concurrency, reply correlation, timeout handling, and error
  propagation MUST be exercised end-to-end against a broker, never asserted against a stub.
- Where a real integration path exists, substituting a mock for it MUST be treated as a gap in
  coverage rather than as coverage.
- The Gatling simulations `KafkaGatlingTest`, `KafkaFailureModesGatlingTest`,
  `KafkaJavaapiMethodsGatlingTest` and `KafkaConcurrencyLoadTest` MUST keep running against the
  Compose stack, under coverage, alongside `sbt test`.

Rationale: Rebalancing, offset-commit timing, and correlation races are precisely the behaviors
a mock reproduces incorrectly, and precisely the behaviors this plugin exists to get right.

### III. Layer Separation & Single Wire Contract

`KafkaSender` sends, `KafkaMessageTracker` and `KafkaMessageTrackerPool` track, and
`DynamicKafkaConsumer` consumes. These responsibilities MUST NOT be merged into one another.

- `KafkaProtocolMessage` is the single wire representation and `KafkaMatcher` the single matching
  contract. Extend them. Parallel message or matcher types MUST NOT be introduced.
- Actions MUST receive their collaborators by injection and MUST NOT construct them internally, so
  each layer stays independently testable.
- Control flow MUST NOT be expressed through exceptions, and dead or duplicated code MUST NOT be
  merged.
- **Documentation-only comments:** Code comments MUST be used strictly for documentation
  attached to packages or declarations (public API docs, docstrings, generated or contract
  documentation) and mandatory tool directives (`// Deprecated:`, `//nolint:` with reason,
  `//go:`, `# shellcheck disable=`, action SHA version pins, or compiler-warning suppressions).
  Explanatory comments inside function, method, or test bodies — whether explaining what or
  why, or excusing hacks, workarounds, or unclear code — are FORBIDDEN: fix the underlying
  code or design so it is self-explanatory. Where code you change holds such a comment, remove
  it and rework the code it excuses.
- Abstraction is introduced when a second real caller exists, not in anticipation of one. In public
  API surface a speculative abstraction immediately becomes a compatibility obligation under
  Principle I.

Rationale: Send, track, and consume fail independently and under different conditions. Keeping
them separate is what makes a failure attributable to one of them; one wire type and one matching
contract are what keep that attribution meaningful across the Scala and Java surfaces.

### IV. Test-First for Behavior Change (NON-NEGOTIABLE)

Every behavior change is driven by a test that failed first, and MUST land with a test that fails
before the change and passes after it.

- Every behavior change is driven by a test that failed first, run via the verified commands in
  `.specify/memory/tdd-profile.md`: a test exists and has been observed failing, for the right
  reason, before the code that makes it pass; failure output is recorded in
  `specs/<feature>/tdd/cycle-log.md`.
- Test tasks are not optional: `tasks.md` places each behavior's test task before its
  implementation task, and the implementation task is not started until the test is red.
- Tests are never weakened, skipped, deleted, or filtered out to reach green. When a test
  and the code disagree, `spec.md` decides which is wrong.
- Every acceptance criterion in `spec.md` has at least one acceptance test that exercises the
  real entry point.
- Refactoring happens only on a green suite while keeping behavior tests intact.
- Test strength is verified, not assumed: mutation testing on the changed files where a
  mutation tool exists, and a deliberate-mutant spot check where it does not.
- A bug fix MUST include a test that reproduces the bug against the pre-fix code.
- Pure refactors that change no observable behavior are exempt from new tests and MUST be
  demonstrable as such by the existing suite passing unchanged.
- A refactoring never changes a test in the same commit as a behavior change.

Rationale: This plugin's failures are asynchronous and intermittent — a missed reply, a
mistimed commit, a leaked consumer. Only a test written to fail first proves the fix addresses the
reported behavior rather than coincidentally hiding it.

### V. Technology & Compatibility Constraints

- Scala 2.13 on sbt, Java 17+. `build.sbt`, `project/Dependencies.scala`, and
  `project/plugins.sbt` are the single source of truth for language, Gatling, Kafka, and Avro
  versions. This constitution MUST NOT restate those version numbers.
- Avro4s and Confluent Schema Registry support is `provided` scope and MUST remain optional: the
  plugin MUST stay usable with plain serialization and no Schema Registry on the classpath.
- New dependencies and non-Scala-Steward upgrades require approval before merge. Adding a
  dependency to the published artifact's `compile` scope is an API-surface decision governed by
  Principle I.
- Gatling compatibility is per-release-line and published in the README compatibility table. That
  table MUST be updated in the same PR that changes a supported Gatling version.
- `.github/workflows/` is the source of truth for formatting, compile, test, coverage, and release
  behavior. Local commands mirror CI; where the two disagree, CI is correct and the local command
  is fixed.

Rationale: every dependency and supported version of a published plugin reaches the load tests
built on it, so each is chosen deliberately and written in one place.

### VI. Release Discipline

- Releases are manual and tag-driven. The version comes from the tag via dynver.
- Tags are valid only on `main` or `release/*`.
- A published tag MUST NEVER be deleted and a version number MUST NEVER be reused.

Rationale: Maven Central is immutable; a wrong release cannot be taken back.

## Governance

- This constitution supersedes every other practice document in the repository; `AGENTS.md`
  MUST agree with it, and where the two conflict this document wins. `AGENTS.md` MUST be
  corrected in the same pull request that surfaces the conflict.
- It is changed by a pull request that the maintainer merges. An amendment that leaves
  `AGENTS.md` or `README.md` contradicting a principle is incomplete and MUST NOT merge.
- Versioning, independent of the plugin's release version: MAJOR — a principle is removed or
  redefined incompatibly; MINOR — a principle is added or materially expanded; PATCH — wording
  with no change of meaning.
- A plan's Constitution Check names only the principles the change touches.
- A deviation from a principle is permitted only when it is recorded in the plan's Complexity
  Tracking table with the rejected simpler alternative named.

**Version**: 2.1.0 | **Ratified**: 2026-07-31 | **Last Amended**: 2026-12-25
