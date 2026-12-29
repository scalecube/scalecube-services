package io.scalecube.services.transport.rsocket;

import io.scalecube.services.api.ServiceMessage;
import io.scalecube.services.transport.api.DataCodec;
import io.scalecube.services.transport.api.ServiceMessageDataDecoder;
import java.lang.reflect.Type;
import java.util.Collection;
import java.util.Objects;

public class ServiceMessageByteBufDataDecoder implements ServiceMessageDataDecoder {

  private final ServiceMessageCodec messageCodec;

  public ServiceMessageByteBufDataDecoder() {
    this(new ServiceMessageCodec());
  }

  public ServiceMessageByteBufDataDecoder(Collection<DataCodec> dataCodecs) {
    this(new ServiceMessageCodec(null, dataCodecs));
  }

  public ServiceMessageByteBufDataDecoder(ServiceMessageCodec messageCodec) {
    this.messageCodec = Objects.requireNonNull(messageCodec, "messageCodec");
  }

  @Override
  public ServiceMessage decodeData(ServiceMessage message, Type dataType) {
    return messageCodec.decodeData(message, dataType, false);
  }

  @Override
  public ServiceMessage copyData(ServiceMessage message, Type dataType) {
    return messageCodec.decodeData(message, dataType, true);
  }

  @Override
  public void releaseData(ServiceMessage message) {
    ReferenceCountUtil.safestRelease(message.data());
  }
}
