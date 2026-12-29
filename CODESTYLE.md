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

// ✅ the compiler warns about a forgotten case
sealed trait Auth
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

## No `.get`, no `.head`

```scala
// ❌
if (reply.isDefined) handle(reply.get) else retry()

// ✅
reply match {
  case Some(message) => handle(message)
  case None          => retry()
}
```

`fold` on an `Option` only where it reads at once.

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

## Do not overdo it

- No type for a single branch.
- A `var` or `while` is fine where it is the plainest form: state private to an actor, a hot path inside a pure function.
- No cats or ZIO for a couple of places.

## Also

- Public methods declare their types, above all in a library.
- Effects at the edges; the logic is tested without a broker or Gatling.

## Enforcement

CI runs Scalafix on the plugin, not on the projects under `examples/`. In main code (`.scalafix.conf`) it bans `var`, `while`, `return`, casts and type tests, finalizers, XML literals, `== null` and `!= null`, `Thread.sleep` and `println(`. In test code (`.scalafix-test.conf`), which waits on a real broker, polls and probes nulls on purpose, it bans only `return`, finalizers and XML literals. In both it checks import order, unused imports, privates and locals, and declared types of public members other than the trivial ones. `sbt scalafixAll scalafmtAll` applies the fixes. The other rules here, such as no `.get` and no `catch Throwable`, are for review.

A suppression is `// scalafix:ok <Rule>` on the line, where a Java or Gatling signature leaves no other way, or where a `var` or `while` is the plainest form.
