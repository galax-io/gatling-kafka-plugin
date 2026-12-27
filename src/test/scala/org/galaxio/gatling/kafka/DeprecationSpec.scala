package org.galaxio.gatling.kafka

import java.nio.file.{Files, Path, Paths}
import scala.jdk.CollectionConverters._
import scala.reflect.runtime.universe._
import scala.util.{Try, Using}

/** The Scala API that 3.0.0 replaces says so. Symbols are looked up by name: a reference to one of them would itself need a
  * suppression.
  */
final class DeprecationSpec extends munit.FunSuite {

  import DeprecationSpec.Expected

  private val Root   = "org.galaxio.gatling.kafka"
  private val mirror = runtimeMirror(getClass.getClassLoader)

  private def classNamed(name: String): ClassSymbol   = mirror.staticClass(s"$Root.$name")
  private def objectNamed(name: String): ModuleSymbol = mirror.staticModule(s"$Root.$name")

  /** The class and the object of this name, whichever are declared: reflection answers for a missing one with `NoType`. */
  private def companions(name: String): Seq[Symbol] =
    Seq(Try(classNamed(name): Symbol), Try(objectNamed(name): Symbol)).flatMap(_.toOption).filter(_.info != NoType)

  private def classes(message: String)(names: String*): Seq[Expected] =
    names.map(name => Expected(s"class $name", classNamed(name), message))

  private def objects(message: String)(names: String*): Seq[Expected] =
    names.map(name => Expected(s"object $name", objectNamed(name), message))

  private def methods(message: String)(owner: Symbol, names: String*): Seq[Expected] =
    names.flatMap { name =>
      val overloads = owner.info.member(TermName(name)).alternatives.filter(_ != NoSymbol)
      assert(overloads.nonEmpty, s"${owner.fullName} has no member $name")
      overloads.map(overload => Expected(s"${owner.fullName}.$name${overload.info}", overload, message))
    }

  private val requestBuilder = classNamed("request.builder.KafkaRequestBuilderBase")
  private val requestReply   = requestBuilder.info.member(TermName("ReqRepBase"))
  private val replyIn        = requestReply.info.member(TypeName("RRInTopicStep"))
  private val replyOut       = requestReply.info.member(TypeName("RROutTopicStep"))

  private val replaced: Seq[Expected] = {
    import DeprecationContract._

    val protocol = classes(Protocol)(
      "protocol.KafkaProtocolBuilder",
      "protocol.KafkaProtocolBuilder.KPProducerSettingsStep",
      "protocol.KafkaProtocolBuilder.KPConsumeSettingsStep",
      "protocol.KafkaProtocol",
      "protocol.KafkaProtocol.KafkaMatcher",
      "protocol.KafkaProtocol.KafkaMessageMatcher",
      "protocol.KafkaComponents",
    ) ++ objects(Protocol)(
      "protocol.KafkaProtocol",
      "protocol.KafkaProtocol.KafkaKeyMatcher",
      "protocol.KafkaProtocol.KafkaValueMatcher",
    ) ++
      methods(Protocol)(objectNamed("protocol.KafkaProtocolBuilder"), "producerSettings", "properties") ++
      methods(Protocol)(classNamed("protocol.KafkaProtocolBuilder.KPProducerSettingsStep"), "consumeSettings") ++
      methods(Protocol)(classNamed("protocol.KafkaProtocolBuilder.KPConsumeSettingsStep"), "timeout", "withDefaultTimeout") ++
      methods(Protocol)(classNamed("protocol.KafkaProtocolBuilder"), "matchByValue", "matchByMessage")

    val request = classes(Request)(
      "request.builder.KafkaRequestBuilderBase",
      "request.builder.KafkaRequestBuilderBase.OnlyPublishStep",
      "request.builder.KafkaRequestBuilder",
      "request.builder.KafkaAttributes",
      "request.KafkaProtocolMessage",
      "actions.KafkaRequestActionBuilder",
      "actions.KafkaRequestReplyActionBuilder",
    ) ++ objects(Request)("request.KafkaProtocolMessage") ++
      Seq(replyIn, replyOut).map(step => Expected(s"class ${step.fullName}", step, Request)) ++
      Seq(Expected(s"object ${requestReply.fullName}", requestReply, Request)) ++
      methods(Request)(requestBuilder, "topic", "requestReply") ++
      methods(Request)(classNamed("request.builder.KafkaRequestBuilderBase.OnlyPublishStep"), "send") ++
      methods(Request)(requestReply, "requestTopic") ++
      methods(Request)(replyIn, "replyTopic") ++
      methods(Request)(replyOut, "send")

    val codec = objects(Codec)("request.ConfluentSerdes", "checks.AvroBodyCheckBuilder") ++
      methods(Codec)(classNamed("request.KafkaSerdesImplicits"), "serdeClass", "avroSerde") ++
      methods(Codec)(objectNamed("avro4s"), "serdeAvro4s") ++
      methods(Codec)(classNamed("checks.KafkaCheckSupport"), "avroBody", "simpleCheck") ++
      methods(Codec)(classNamed("actions.KafkaRequestReplyActionBuilder"), "check")

    val transportTypes =
      Seq("client.KafkaSender", "client.DynamicKafkaConsumer", "client.KafkaMessageTracker", "client.KafkaMessageTrackerPool")

    protocol ++ request ++ codec ++ classes(Transport)(transportTypes: _*) ++ objects(Transport)(transportTypes: _*)
  }

  private val typesThatStay = Set(
    "Predef",
    "KafkaDsl",
    "package",
    "avro4s",
    "actions.KafkaAction",
    "actions.KafkaRequestAction",
    "actions.KafkaRequestReplyAction",
    "checks.KafkaCheckMaterializer",
    "checks.KafkaCheckSupport",
    "checks.KafkaMessagePreparer",
    "request.KafkaSerdesImplicits",
  )

  private val plainSerdes = Seq(
    "stringSerde",
    "longSerde",
    "javaLongSerde",
    "byteArraySerde",
    "bytesSerde",
    "byteBufferSerde",
    "shortSerde",
    "javaShortSerde",
    "floatSerde",
    "javaFloatSerde",
    "doubleSerde",
    "javaDoubleSerde",
    "intSerde",
    "javaIntegerSerde",
    "uuidSerde",
  )

  private def annotationsOf(symbol: Symbol): Seq[Annotation] = {
    symbol.info
    val annotated = symbol +: (if (symbol.isTerm && symbol.asTerm.isGetter) Seq(symbol.asTerm.accessed) else Nil)
    annotated.flatMap(_.annotations)
  }

  /** Whether a symbol is deprecated in any way: with or without a message, by the Scala annotation or the Java one. */
  private def isDeprecated(symbol: Symbol): Boolean =
    annotationsOf(symbol).exists { annotation =>
      annotation.tree.tpe =:= typeOf[deprecated] || annotation.tree.tpe =:= typeOf[java.lang.Deprecated]
    }

  /** Message and version of the `@deprecated` of a symbol. */
  private def deprecation(symbol: Symbol): Option[(String, String)] =
    annotationsOf(symbol)
      .find(_.tree.tpe =:= typeOf[deprecated])
      .map(_.tree.collect { case Literal(Constant(text: String)) => text })
      .collect { case List(message, since) => message -> since }

  test("every replaced Scala type and method names its replacement and the version that marked it") {
    val wrong = replaced.flatMap { expected =>
      val actual = deprecation(expected.symbol)
      Option.when(!actual.contains(expected.message -> DeprecationContract.Since))(
        s"${expected.name}: ${actual.getOrElse("not deprecated")}",
      )
    }

    assert(wrong.isEmpty, s"${wrong.size} of ${replaced.size}:\n${wrong.mkString("\n")}")
  }

  test("the names that stay in 3.0.0 are not deprecated") {
    val dsl        = classNamed("KafkaDsl")
    val staying    = Seq(
      objectNamed("Predef"),
      dsl,
      objectNamed("protocol.KafkaProtocolBuilder"),
      objectNamed("request.builder.KafkaRequestBuilderBase"),
      objectNamed("avro4s"),
    ) ++ typesThatStay.toSeq.flatMap(companions)
    val members    = dsl.info.member(TermName("kafka")).alternatives ++
      plainSerdes.map(name => dsl.info.member(TermName(name)))
    val deprecated = (staying ++ members).filter(isDeprecated).map(_.fullName)

    assertEquals(dsl.info.member(TermName("kafka")).alternatives.size, 2)
    assert(!members.contains(NoSymbol), s"a name that stays is gone: $members")
    assertEquals(deprecated, Seq.empty[String])
  }

  test("every public Scala type is either replaced or known to stay") {
    val published = DeprecationContract
      .topLevelTypes(Root)
      .map(_.stripPrefix(s"$Root."))
      .filterNot(_.startsWith("javaapi."))
      .filter { name =>
        name == "package" || companions(name).exists(symbol => symbol.isPublic && symbol.privateWithin == NoSymbol)
      }
    val marked    = replaced.map(_.symbol.fullName.stripPrefix(s"$Root.")).toSet

    assert(published.size > typesThatStay.size, s"only ${published.size} types found")
    assertEquals(published.filterNot(name => marked(name) || typesThatStay(name)), Seq.empty[String])
  }

  test("no published text names a 3.0.0 method that was rejected") {
    val rejected  = """\b(publishTo|awaitOn|watchOn)\b|\bexchange\(""".r
    val generated = Set("target", "build", ".gradle", "node_modules")

    def textsUnder(root: Path): Seq[Path] =
      Using.resource(Files.walk(root)) { paths =>
        paths.iterator.asScala
          .filter(path => Files.isRegularFile(path) && !path.iterator.asScala.exists(part => generated(part.toString)))
          .filter(path => Seq(".scala", ".java", ".kt", ".md").exists(path.toString.endsWith))
          .toSeq
      }

    val texts = Seq("src/main", "examples", "docs").flatMap(root => textsUnder(Paths.get(root))) :+ Paths.get("README.md")
    val found = texts.filter(path => rejected.findFirstIn(Files.readString(path)).nonEmpty).map(_.toString)

    assert(texts.size > 50, s"only ${texts.size} files read")
    assertEquals(found, Seq.empty[String])
  }
}

object DeprecationSpec {

  final case class Expected(name: String, symbol: Symbol, message: String)
}
