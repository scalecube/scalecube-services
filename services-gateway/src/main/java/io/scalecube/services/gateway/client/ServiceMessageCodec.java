package io.scalecube.services.gateway.client;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufInputStream;
import io.scalecube.services.api.ErrorData;
import io.scalecube.services.api.ServiceMessage;
import io.scalecube.services.exceptions.MessageCodecException;
import io.scalecube.services.transport.api.DataCodec;
import java.lang.reflect.Type;
import java.util.Collection;
import java.util.Map;
import java.util.Objects;

public final class ServiceMessageCodec {

  private final Map<String, DataCodec> dataCodecs;

  public ServiceMessageCodec() {
    this(DataCodec.defaults());
  }

  public ServiceMessageCodec(Collection<DataCodec> dataCodecs) {
    this.dataCodecs = DataCodec.withDefaults(dataCodecs);
  }

  /**
   * Decode message using this codec's configured {@link DataCodec}s.
   *
   * @param message the original message (with {@link ByteBuf} data)
   * @param dataType the type of the data
   * @return a new Service message that upon {@link ServiceMessage#data()} returns the actual data
   *     (of type data type)
   * @throws MessageCodecException when decode fails
   */
  public ServiceMessage decodeData(ServiceMessage message, Type dataType)
      throws MessageCodecException {
    return decodeData(dataCodecs, message, dataType);
  }

  /**
   * Decode message using the provided {@code dataCodecs}.
   *
   * @param dataCodecs data codecs (merged over defaults if null/subset)
   * @param message the original message (with {@link ByteBuf} data)
   * @param dataType the type of the data
   * @return a new Service message that upon {@link ServiceMessage#data()} returns the actual data
   *     (of type data type)
   * @throws MessageCodecException when decode fails
   */
  public static ServiceMessage decodeData(
      Collection<DataCodec> dataCodecs, ServiceMessage message, Type dataType)
      throws MessageCodecException {
    return decodeData(DataCodec.withDefaults(dataCodecs), message, dataType);
  }

  private static ServiceMessage decodeData(
      Map<String, DataCodec> dataCodecs, ServiceMessage message, Type dataType)
      throws MessageCodecException {
    if (dataType == null
        || !message.hasData(ByteBuf.class)
        || ((ByteBuf) message.data()).readableBytes() == 0
        || ByteBuf.class == dataType) {
      return message;
    }

    Object data;
    Type targetType = message.isError() ? ErrorData.class : dataType;

    ByteBuf dataBuffer = message.data();
    try (ByteBufInputStream inputStream = new ByteBufInputStream(dataBuffer, true)) {
      final String contentType = message.dataFormatOrDefault();
      DataCodec dataCodec = dataCodecs.get(contentType);
      Objects.requireNonNull(
          dataCodec, "[decodeData] dataCodec not found for '" + contentType + "'");
      data = dataCodec.decode(inputStream, targetType);
    } catch (Throwable ex) {
      throw new MessageCodecException("Failed to decode service message data", ex);
    }

    return ServiceMessage.from(message).data(data).build();
  }
}
