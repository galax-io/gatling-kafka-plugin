# Code style

Functional, pragmatic Scala. The same rules apply to Gatling simulations. This is about how code looks, not how to load test.

## Logic is pure, `session` stays outside

```scala
// ❌ the choice can only be tested through a Session
exec(session => products.filter(_.stock > 0).sortBy(_.price).headOption.fold(session)(p => session.set("productId", p.id)))

// ✅
def cheapestInStock(products: Seq[Product]): Option[Product] =
  products.filter(_.stock > 0).sortBy(_.price).headOption
```

## Closed sets are types

```scala
// ❌ "tokn" compiles, and `token` means nothing when auth is "anonymous"
def header(auth: String, token: String): Map[String, String]

// ✅ the compiler errors on a forgotten case (no catch-all `_ =>`)
sealed trait Auth extends Product with Serializable
object Auth {
  case object Anonymous                 extends Auth
  final case class Token(value: String) extends Auth
}

def header(auth: Auth): Map[String, String] =
  auth match {
    case Auth.Anonymous    => Map.empty
    case Auth.Token(value) => Map("Authorization" -> s"Bearer $value")
  }
```

Do not add `case _ =>` on a `sealed` ADT — Scala 2.13 checks sealed match exhaustiveness by default (escalated under `-Werror` / `-Xfatal-warnings`). A wildcard `_ =>` is fine on non-ADT tuple matches such as `(Option[A], Option[B])`. Extend `Product with Serializable` in Scala 2.13 when LUB inference would otherwise widen collections or branches.

## Errors are values, exceptions stop at the edge

```scala
// ❌ catches OutOfMemoryError too
try Right(consumer.poll(timeout))
catch { case e: Throwable => Left(e) }

// ❌ the signature promises an Int
def port(raw: String): Int = if (raw.toInt > 0) raw.toInt else throw new IllegalArgumentException(raw)

// ✅
Try(consumer.poll(timeout)).toEither

def parsePort(raw: String): Either[String, Int] =
  raw.toIntOption.filter(port => port > 0 && port < 65536).toRight(s"bad port: $raw")
```

At Gatling boundaries, wrap throwing driver calls with `safely(msg => s"context: $msg")(driverCall().success)` so exceptions become `Validation[T]` `Failure`s (`safely` takes `String => String` and `=> Validation[T]`).

## One generator is `map`, several are `for`

```scala
// ❌
for { id <- session("id").validate[String] } yield s"order-$id"

session("id").validate[String].flatMap(id => session("amount").validate[Int].map(amount => Order(id, amount)))

// ✅
session("id").validate[String].map(id => s"order-$id")

for {
  id     <- session("id").validate[String]
  amount <- session("amount").validate[Int]
} yield Order(id, amount)
```

Keep one monad per `for` (lift `Option`/`Try`/`Either` into `Validation` explicitly) and keep `yield` pure. Do not put a refutable pattern such as `Some(x)` left of `<-`: on `Validation` a mismatch turns into a generic `Failure` rather than a domain error. `Either` has no `withFilter`, so there neither that nor a tuple pattern `(a, b) <-` compiles.

## The invalid cannot be built

```scala
// ❌ Delay(-1) compiles and runs
final case class Delay(millis: Long)

// ✅
final class Delay private (val millis: Long)
object Delay {
  def apply(millis: Long): Either[String, Delay] =
    Either.cond(millis > 0, new Delay(millis), s"delay must be positive: $millis")
}
```

## Collections instead of accumulators

```scala
// ❌
var sum = 0
for (p <- products) sum += p.price * p.stock

val ids = results.filter(_.isRight).map(_.toOption.get)

// ✅
val sum                = products.foldLeft(0)((acc, p) => acc + p.price * p.stock)
val ids                = results.collect { case Right(id) => id }
val (errors, accepted) = results.partitionMap(identity)
```

Use immutable collections in main code (`scala.collection.mutable` is banned by `.scalafix.conf`). For zero-allocation loops or retries, write a local `@tailrec` function with immutable parameters.

## No `.get`, no `.head`, no refutable `val` patterns

```scala
// ❌
if (reply.isDefined) handle(reply.get) else retry()
val Some(message) = reply

// ✅
reply match {
  case Some(message) => handle(message)
  case None          => retry()
}
```

`fold` or `foreach` on an `Option` only where it reads at once. `val Some(x) = ...` and `val h :: t = ...` are banned by `DisableSyntax.noValPatterns`.

## Idiomatic `Option`

```scala
// ❌ disguises a null check, wraps just to filter, unwraps to a sentinel, or nests inverted folds
require(Option(keys).isDefined, "Keys list must not be null")
Some(normalized).filter(_.nonEmpty)
Option(path).getOrElse("") match {
  case ""      => ""
  case present => present.trim
}
Option(uri.getScheme).map(_.toLowerCase).getOrElse("") == "http"
saveAsVar match {
  case Some(k) => result.fold(session)(v => session.set(k, v))
  case None    => session
}

// ✅ direct, native Option combinators and pattern matching
val validKeys = requireNonNull(keys, "Keys list must not be null")
Option.when(normalized.nonEmpty)(normalized)
Option(path) match {
  case None | Some("") => ""
  case Some(present)   => present.trim
}
Option(uri.getScheme).exists(_.equalsIgnoreCase("http"))
(saveAsVar, result) match {
  case (Some(k), Some(v)) => session.set(k, v)
  case _                  => session
}
```

Use `.exists(p)` / `.forall(p)` / `.contains(v)` instead of `.map(p).getOrElse(false)`. Prefer `match` (including tuple match) or `.map(f).getOrElse(default)` over `Option.fold` whenever branches are non-trivial or nested (`fold` puts `None` first, inverting the natural reading order).

## A function is a value, not an underscore

```scala
// ❌
def orderBody(session: Session): Validation[String] = ???
StringBody(orderBody _)

// ✅
val orderBody: Expression[String] = session => session("id").validate[String]
StringBody(orderBody)
```

## Chains in a simulation have names

```scala
// ❌
scenario("Buyer")
  .exec(http("Login").post("/login").check(jsonPath("$.token").saveAs("token")))
  .exec(http("Search").get("/items").check(jsonPath("$.items[0].id").saveAs("itemId")))

// ✅
object Shop {
  val login: ChainBuilder  = exec(http("Login").post("/login").check(jsonPath("$.token").saveAs("token")))
  val search: ChainBuilder = exec(http("Search").get("/items").check(jsonPath("$.items[0].id").saveAs("itemId")))
}

val buyer = scenario("Buyer").exec(Shop.login, Shop.search)
```

## `Validation`, `Expression`, and `Session` in Gatling

- `Validation[T]` is fail-fast: `flatMap` and `for` stop at the first `Failure`. Collect failures explicitly only when all independent arguments should be reported at once.
- Accept `Expression[T]` (`Session => Validation[T]`) for dynamic DSL parameters, and evaluate each expression lazily and at most once per action run.
- `Session` is immutable: never discard the returned `Session`, batch writes with `setAll`, prefer `session("key").validate[T]` over `attributes("key").asInstanceOf[T]`, and never store mutable objects inside `Session` attributes.

```scala
// ❌ discards the returned Session and chains redundant single-key sets
session.set("a", 1)
val nextSession = maybeId.fold(session)(id => session.set("id", id)).set("ok", true)

// ✅
val nextSession = maybeId match {
  case Some(id) => session.setAll("id" -> id, "ok" -> true)
  case None     => session.set("ok", true)
}
```

## `Action`, `Check`, and DSL builders

```scala
// ❌ mixes expression resolution and I/O; drops next ! on failure
override def execute(session: Session): Unit =
  commandFactory(session).foreach { cmd => send(cmd); next ! session }

// ✅ pure resolution, thin shell, virtual user always advances
private[kafka] def resolve(session: Session): Validation[KafkaProtocolMessage] =
  for {
    topic   <- producerTopic(session)
    payload <- serializeValue(topic, session)
  } yield buildMessage(topic, payload)

override def execute(session: Session): Unit =
  resolve(session) match {
    case Success(msg) =>
      val start = clock.nowMillis
      dispatch(msg, session, start)
    case Failure(msg) =>
      crashAndAdvance(session, msg)
  }
```

- **Always advance the virtual user:** every path (`Success`, `Failure`, caught exception, async callback) must call `next ! updatedSession` (or `next ! session.markAsFailed`).
- Use `ctx.coreComponents.clock.nowMillis` instead of `System.currentTimeMillis()`.
- In `Check` extractors, keep all three outcomes distinct: `Success(Some(v))`, `Success(None)` (required for `.optional` / `.notExists`), and `Failure(msg)`. Always forward `updatedSession` returned by `Check.check`.
- Keep DSL builders immutable (`final case class` + `.copy(...)`), and never pin the head of a `LazyList` in a `val` inside a `Feeder`.

## Controlled mutability

- **Strictly immutable:** public APIs, DSL builders, domain/config ADTs, setup-time code, and anything stored in `Session`.
- **Allowed only where justified:** local buffers on verified hot paths, JVM/Kafka client interop (`ProducerRecord`, `ConsumerRecords`), and actor-confined or single-threaded polling state (`DynamicKafkaConsumer`, `KafkaMessageTracker`).
- Always encapsulate mutable buffers locally and return an immutable value; shared state must be demonstrably thread-safe or actor-confined.

## Do not overdo it

- No type for a single branch.
- Prefer `@tailrec` over `var` or `while`; keep a `var` or `while` only where it is genuinely the plainest form, documenting why in the enclosing declaration's Scaladoc and leaving a bare `// scalafix:ok` on the line.
- No cats or ZIO for a couple of places.

## Also

- Public methods declare their types, above all in a library.
- Effects at the edges; the logic is tested without a broker or Gatling.

## Enforcement

CI runs Scalafix on the plugin, not on the projects under `examples/`. In main code (`.scalafix.conf`) it bans `var`, `while`, top-level refutable `val` patterns (`val Some(x) = ...`, `val h :: t = ...`; tuple destructuring is allowed), `collection.mutable`, `return`, casts and type tests, finalizers, XML literals, `== null` and `!= null`, `Thread.sleep`, and `println(`. In test code (`.scalafix-test.conf`), which waits on a real broker, polls and probes nulls on purpose, it bans `return`, finalizers, XML literals, top-level refutable `val` patterns, and auto-tupling. In both it runs `NoAutoTupling` (backed by `-Xlint:adapted-args`), checks import order and removes unused imports (`OrganizeImports.removeUnused = true`, `RemoveUnused.imports = false`), flags unused privates and locals, and checks declared types of public members. `sbt scalafixAll scalafmtAll` applies the fixes. The other rules here, such as no `.get`, no `catch Throwable`, and Gatling `Action`/`Session`/`Check` invariants, are for review.

A suppression is a bare `// scalafix:ok <Rule>` on the line, with its rationale documented in the enclosing declaration's Scaladoc (never as an explanatory comment inside a method body), only where a Java or Gatling signature leaves no other way or where justified mutability is unavoidable.
