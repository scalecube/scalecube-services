package io.scalecube.services.transport.api;

import java.util.Collection;

/**
 * SPI factory for constructing a {@link ServiceMessageDataDecoder} bound to a specific set of
 * {@link DataCodec} instances.
 */
@FunctionalInterface
public interface ServiceMessageDataDecoderFactory {

  /**
   * Creates a {@link ServiceMessageDataDecoder} using the given codecs.
   *
   * @param dataCodecs data codecs (not null)
   * @return decoder instance
   */
  ServiceMessageDataDecoder create(Collection<DataCodec> dataCodecs);
}
