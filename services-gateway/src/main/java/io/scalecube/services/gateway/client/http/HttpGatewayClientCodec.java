package io.scalecube.services.gateway.client.http;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.ByteBufOutputStream;
import io.scalecube.services.api.ServiceMessage;
import io.scalecube.services.exceptions.MessageCodecException;
import io.scalecube.services.gateway.ReferenceCountUtil;
import io.scalecube.services.gateway.client.GatewayClientCodec;
import io.scalecube.services.gateway.client.ServiceMessageCodec;
import io.scalecube.services.transport.api.DataCodec;
import java.lang.reflect.Type;
import java.util.Collection;
import java.util.Collections;
import java.util.Objects;

public final class HttpGatewayClientCodec implements GatewayClientCodec {

  private final DataCodec dataCodec;
  private final ServiceMessageCodec messageCodec;

  /**
   * Constructor for codec which encode/decode client message to/from {@link ByteBuf}.
   *
   * @param dataCodec data message codec.
   */
  public HttpGatewayClientCodec(DataCodec dataCodec) {
    this(dataCodec, Collections.singletonList(Objects.requireNonNull(dataCodec, "dataCodec")));
  }

  /**
   * Constructor for codec which encodes requests with {@code dataCodec} and decodes responses with
   * {@code dataCodecs}.
   *
   * @param dataCodec request data codec.
   * @param dataCodecs response data codecs (merged over defaults).
   */
  public HttpGatewayClientCodec(DataCodec dataCodec, Collection<DataCodec> dataCodecs) {
    this.dataCodec = Objects.requireNonNull(dataCodec, "dataCodec");
    this.messageCodec = new ServiceMessageCodec(dataCodecs);
  }

  @Override
  public ServiceMessage decodeData(ServiceMessage message, Type dataType)
      throws MessageCodecException {
    return messageCodec.decodeData(message, dataType);
  }

  @Override
  public ByteBuf encode(ServiceMessage message) {
    ByteBuf content;

    if (message.hasData(ByteBuf.class)) {
      content = message.data();
    } else {
      content = ByteBufAllocator.DEFAULT.buffer();
      try {
        dataCodec.encode(new ByteBufOutputStream(content), message.data());
      } catch (Throwable t) {
        ReferenceCountUtil.safestRelease(content);
        throw new MessageCodecException(
            "Failed to encode data on message q=" + message.qualifier(), t);
      }
    }

    return content;
  }

  @Override
  public ServiceMessage decode(ByteBuf encodedMessage) {
    return ServiceMessage.builder().data(encodedMessage).build();
  }
}
