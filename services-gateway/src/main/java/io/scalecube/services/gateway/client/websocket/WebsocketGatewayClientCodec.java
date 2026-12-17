package io.scalecube.services.gateway.client.websocket;

import io.netty.buffer.ByteBuf;
import io.scalecube.services.api.ServiceMessage;
import io.scalecube.services.exceptions.MessageCodecException;
import io.scalecube.services.gateway.client.GatewayClientCodec;
import io.scalecube.services.gateway.client.ServiceMessageCodec;
import io.scalecube.services.gateway.websocket.WebsocketServiceMessageCodec;
import io.scalecube.services.transport.api.DataCodec;
import java.lang.reflect.Type;
import java.util.Collection;

public final class WebsocketGatewayClientCodec implements GatewayClientCodec {

  private final WebsocketServiceMessageCodec messageCodec;
  private final ServiceMessageCodec dataDecoder;

  public WebsocketGatewayClientCodec() {
    this(DataCodec.defaults(), true /*always release by default*/);
  }

  public WebsocketGatewayClientCodec(boolean releaseDataOnEncode) {
    this(DataCodec.defaults(), releaseDataOnEncode);
  }

  public WebsocketGatewayClientCodec(Collection<DataCodec> dataCodecs) {
    this(dataCodecs, true /*always release by default*/);
  }

  public WebsocketGatewayClientCodec(
      Collection<DataCodec> dataCodecs, boolean releaseDataOnEncode) {
    this.messageCodec = new WebsocketServiceMessageCodec(dataCodecs, releaseDataOnEncode);
    this.dataDecoder = new ServiceMessageCodec(dataCodecs);
  }

  @Override
  public ServiceMessage decodeData(ServiceMessage message, Type dataType)
      throws MessageCodecException {
    return dataDecoder.decodeData(message, dataType);
  }

  @Override
  public ByteBuf encode(ServiceMessage message) {
    return messageCodec.encode(message);
  }

  @Override
  public ServiceMessage decode(ByteBuf encodedMessage) {
    return messageCodec.decode(encodedMessage);
  }
}
