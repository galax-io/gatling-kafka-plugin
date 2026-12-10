# Gatling Kafka Plugin Documentation

Documentation for `gatling-kafka-plugin` (`main` / `2.x` line), organized into four Diátaxis quadrants so you can move directly to learning, solving a task, looking up an API, or understanding design decisions.

## Tutorials — learning by doing

Step-by-step lessons that guide you through starting a local Kafka stand, publishing the plugin locally, and running your first Scala, Java, Kotlin, or request-reply simulation from start to finish.

[Explore Tutorials](tutorials/README.md)

## How-to guides — task-focused recipes

Goal-oriented guides for practitioners working on real load tests: installing dependencies, producing messages with keys and headers, configuring request-reply correlation, testing Avro with Schema Registry, running examples, and diagnosing failures.

[Explore How-to Guides](how-to/README.md)

## Reference — technical specifications

Accurate, neutral lookup material covering the Scala DSL, the Java and Kotlin `javaapi` facade, protocol defaults, runtime timers, error strings, version compatibility, and upgrade notes.

[Explore Reference](reference/README.md)

## Explanation — architecture and design rationale

Background reading on why the plugin separates sending, tracking, and consuming, how request-reply ordering and fetch-position readiness prevent race conditions, why failures are reported the way they are, and how optional Schema Registry dependencies keep plain builds clean.

[Explore Explanation](explanation/README.md)
