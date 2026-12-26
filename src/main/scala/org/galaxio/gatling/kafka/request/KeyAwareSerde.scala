package org.galaxio.gatling.kafka.request

import org.apache.kafka.common.serialization.{Serde, Serializer}

/** A serde that serializes a record's key differently from its value.
  *
  * The same instance can stand on both the key and the value of a request, so the sending side has to say which one it needs:
  * `serializer()` is the one for values, `keySerializer()` the one for keys.
  *
  * Every simulation loads this file, so it must not name an `io.confluent` type.
  */
private[kafka] trait KeyAwareSerde[T] extends Serde[T] {
  def keySerializer(): Serializer[T]
}

private[kafka] object KeyAwareSerde {

  /** The serializer to use for keys: the serde's own one, unless it keeps a separate one for them. */
  def keySerializerOf[T](serde: Serde[T]): Serializer[T] = serde match {
    case keyAware: KeyAwareSerde[T] => keyAware.keySerializer()
    case other                      => other.serializer()
  }
}
