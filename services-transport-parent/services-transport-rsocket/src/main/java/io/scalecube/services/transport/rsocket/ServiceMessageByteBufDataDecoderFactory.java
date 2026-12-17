package io.scalecube.services.transport.rsocket;

import io.scalecube.services.transport.api.DataCodec;
import io.scalecube.services.transport.api.ServiceMessageDataDecoder;
import io.scalecube.services.transport.api.ServiceMessageDataDecoderFactory;
import java.util.Collection;

public final class ServiceMessageByteBufDataDecoderFactory
    implements ServiceMessageDataDecoderFactory {

  @Override
  public ServiceMessageDataDecoder create(Collection<DataCodec> dataCodecs) {
    return new ServiceMessageByteBufDataDecoder(dataCodecs);
  }
}
