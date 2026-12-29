package io.scalecube.services.transport.api;

import io.scalecube.services.api.ServiceMessage;
import java.lang.reflect.Type;
import java.util.Collection;
import java.util.ServiceLoader;
import java.util.stream.StreamSupport;

final class DefaultDataDecoder {

  private static final ServiceMessageDataDecoder NOOP_DECODER =
      new ServiceMessageDataDecoder() {
        @Override
        public ServiceMessage decodeData(ServiceMessage message, Type type) {
          return message;
        }

        @Override
        public ServiceMessage copyData(ServiceMessage message, Type type) {
          return message;
        }
      };

  private static final ServiceMessageDataDecoderFactory FACTORY =
      StreamSupport.stream(
              ServiceLoader.load(ServiceMessageDataDecoderFactory.class).spliterator(), false)
          .findFirst()
          .orElse(null);

  static final ServiceMessageDataDecoder DEFAULT_INSTANCE = create(DefaultDataCodecs.VALUES);

  private DefaultDataDecoder() {
    // Do not instantiate
  }

  static ServiceMessageDataDecoder create(Collection<DataCodec> dataCodecs) {
    if (FACTORY == null) {
      return NOOP_DECODER;
    }
    return FACTORY.create(DataCodec.withDefaults(dataCodecs).values());
  }
}
