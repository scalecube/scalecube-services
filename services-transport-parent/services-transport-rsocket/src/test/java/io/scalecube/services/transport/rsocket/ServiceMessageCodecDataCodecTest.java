package io.scalecube.services.transport.rsocket;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.scalecube.services.api.ServiceMessage;
import io.scalecube.services.exceptions.MessageCodecException;
import io.scalecube.services.transport.api.DataCodec;
import io.scalecube.services.transport.api.HeadersCodec;
import io.scalecube.services.transport.api.JdkCodec;
import io.scalecube.services.transport.api.ServiceMessageDataDecoder;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

class ServiceMessageCodecDataCodecTest {

  private static final String CUSTOM_JSON_TYPE = "application/json";
  private static final String CUSTOM_BINARY_TYPE = "application/x-custom";

  @Test
  void customCodecUsedForBothEncodeAndDecodeWithoutStaticLeak() {
    final DataCodec codecA = new TaggedCodec(CUSTOM_JSON_TYPE, "A:");
    final DataCodec codecB = new TaggedCodec(CUSTOM_JSON_TYPE, "B:");

    final ServiceMessageCodec messageCodecA =
        new ServiceMessageCodec(HeadersCodec.DEFAULT_INSTANCE, List.of(codecA));
    final ServiceMessageCodec messageCodecB =
        new ServiceMessageCodec(HeadersCodec.DEFAULT_INSTANCE, List.of(codecB));
    final ServiceMessageDataDecoder decoderA = ServiceMessageDataDecoder.create(List.of(codecA));
    final ServiceMessageDataDecoder decoderB = ServiceMessageDataDecoder.create(List.of(codecB));

    assertInstanceOf(ServiceMessageByteBufDataDecoder.class, decoderA);
    assertInstanceOf(ServiceMessageByteBufDataDecoder.class, decoderB);

    final ServiceMessage encodedA =
        messageCodecA.encodeAndTransform(
            ServiceMessage.builder().qualifier("svc/a").data("hello").build(),
            (dataBuf, headersBuf) -> messageCodecA.decode(dataBuf, headersBuf));
    final ServiceMessage encodedB =
        messageCodecB.encodeAndTransform(
            ServiceMessage.builder().qualifier("svc/b").data("hello").build(),
            (dataBuf, headersBuf) -> messageCodecB.decode(dataBuf, headersBuf));

    assertEquals(
        "A:hello", ((ByteBuf) encodedA.data()).toString(StandardCharsets.UTF_8));
    assertEquals(
        "B:hello", ((ByteBuf) encodedB.data()).toString(StandardCharsets.UTF_8));

    // copyData decodes without releasing the buffer; decodeData releases it afterwards
    final ServiceMessage copiedA = decoderA.copyData(encodedA, String.class);
    assertEquals("decoded(A):hello", copiedA.data());
    assertEquals(1, ((ByteBuf) encodedA.data()).refCnt());
    assertEquals("decoded(A):hello", decoderA.decodeData(encodedA, String.class).data());
    assertEquals(0, ((ByteBuf) encodedA.data()).refCnt());

    assertEquals("decoded(B):hello", decoderB.decodeData(encodedB, String.class).data());
    assertEquals(0, ((ByteBuf) encodedB.data()).refCnt());
  }

  @Test
  void defaultsWorkWhenNoCustomCodecGiven() throws Exception {
    final ServiceMessageCodec defaultCodec = new ServiceMessageCodec();
    final ServiceMessageDataDecoder defaultDecoder = ServiceMessageDataDecoder.defaults();

    final ServiceMessage message =
        defaultCodec.encodeAndTransform(
            ServiceMessage.builder()
                .qualifier("svc/default")
                .dataFormat("application/octet-stream")
                .data("jdk-payload")
                .build(),
            (dataBuf, headersBuf) -> defaultCodec.decode(dataBuf, headersBuf));

    assertEquals("jdk-payload", defaultDecoder.decodeData(message, String.class).data());

    // Custom codec for another content type does not replace defaults
    final ServiceMessageCodec withCustomOnly =
        new ServiceMessageCodec(
            HeadersCodec.DEFAULT_INSTANCE, List.of(new TaggedCodec(CUSTOM_BINARY_TYPE, "X:")));
    final ByteArrayOutputStream baos = new ByteArrayOutputStream();
    new JdkCodec().encode(baos, "still-default");
    final ByteBuf rawBuf = Unpooled.wrappedBuffer(baos.toByteArray());
    final ServiceMessage octetMessage =
        ServiceMessage.builder()
            .qualifier("svc/jdk")
            .dataFormat("application/octet-stream")
            .data(rawBuf)
            .build();
    final ServiceMessageDataDecoder customDecoder =
        ServiceMessageDataDecoder.create(List.of(new TaggedCodec(CUSTOM_BINARY_TYPE, "X:")));
    assertEquals("still-default", customDecoder.decodeData(octetMessage, String.class).data());

    final ByteBuf customBuf = ByteBufAllocator.DEFAULT.buffer();
    customBuf.writeCharSequence("X:ping", StandardCharsets.UTF_8);
    final ServiceMessage customMessage =
        ServiceMessage.builder()
            .qualifier("svc/custom")
            .dataFormat(CUSTOM_BINARY_TYPE)
            .data(customBuf)
            .build();
    assertEquals("decoded(X):ping", customDecoder.decodeData(customMessage, String.class).data());

    // Default decoder does not see CUSTOM_BINARY_TYPE
    final ByteBuf unknownBuf = Unpooled.copiedBuffer("X:ping", StandardCharsets.UTF_8);
    final ServiceMessage unknownMessage =
        ServiceMessage.builder()
            .qualifier("svc/custom")
            .dataFormat(CUSTOM_BINARY_TYPE)
            .data(unknownBuf)
            .build();
    assertThrows(
        MessageCodecException.class, () -> defaultDecoder.decodeData(unknownMessage, String.class));
  }

  private static final class TaggedCodec implements DataCodec {

    private final String contentType;
    private final String prefix;

    private TaggedCodec(String contentType, String prefix) {
      this.contentType = contentType;
      this.prefix = prefix;
    }

    @Override
    public String contentType() {
      return contentType;
    }

    @Override
    public void encode(OutputStream stream, Object value) throws IOException {
      stream.write((prefix + value).getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public Object decode(InputStream stream, Type type) throws IOException {
      final String text = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
      if (!text.startsWith(prefix)) {
        throw new IOException("Expected prefix '" + prefix + "', got '" + text + "'");
      }
      return "decoded("
          + prefix.substring(0, prefix.length() - 1)
          + "):"
          + text.substring(prefix.length());
    }
  }
}
