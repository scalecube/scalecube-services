package io.scalecube.services.transport.api;

import io.scalecube.services.api.ServiceMessage;
import java.lang.reflect.Type;
import java.util.Collection;
import java.util.Objects;

public interface ServiceMessageDataDecoder {

  /**
   * Returns a decoder backed by {@link DataCodec#defaults()}, or a no-op decoder if no {@link
   * ServiceMessageDataDecoderFactory} is present on the classpath.
   *
   * @return default decoder
   */
  static ServiceMessageDataDecoder defaults() {
    return DefaultDataDecoder.DEFAULT_INSTANCE;
  }

  /**
   * Builds a decoder using the given {@code dataCodecs} (merged over {@link DataCodec#defaults()}),
   * or a no-op decoder if no {@link ServiceMessageDataDecoderFactory} is present on the classpath.
   *
   * @param dataCodecs data codecs (required)
   * @return decoder using the given codecs
   */
  static ServiceMessageDataDecoder create(Collection<DataCodec> dataCodecs) {
    Objects.requireNonNull(dataCodecs, "dataCodecs");
    return DefaultDataDecoder.create(dataCodecs);
  }

  ServiceMessage decodeData(ServiceMessage message, Type type);

  ServiceMessage copyData(ServiceMessage message, Type type);

  /**
   * Releases message data if it is a reference-counted buffer. Used on failure paths where the
   * message was not handed over to a transport or a method invoker. Default: no-op.
   *
   * @param message message whose data to release
   */
  default void releaseData(ServiceMessage message) {}
}
