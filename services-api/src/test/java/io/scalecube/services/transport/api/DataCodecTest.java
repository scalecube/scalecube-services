package io.scalecube.services.transport.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.scalecube.services.ServiceCall;
import io.scalecube.services.api.ServiceMessage;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class DataCodecTest {

  @Test
  void defaultsIsReadOnlyAndContainsJdkCodec() {
    final Collection<DataCodec> defaults = DataCodec.defaults();
    assertTrue(
        defaults.stream().anyMatch(c -> "application/octet-stream".equals(c.contentType())));

    final DataCodec extra = new StringDataCodec("application/x-extra", "extra:");
    assertThrows(UnsupportedOperationException.class, () -> defaults.add(extra));
    assertThrows(UnsupportedOperationException.class, defaults::clear);
    assertThrows(
        UnsupportedOperationException.class,
        () -> {
          final var it = defaults.iterator();
          it.next();
          it.remove();
        });
  }

  @Test
  void getInstanceAndWithDefaultsResolveOverridesPerCollection() {
    final DataCodec customOctetFirst = new StringDataCodec("application/octet-stream", "first:");
    final DataCodec customOctetSecond = new StringDataCodec("application/octet-stream", "second:");
    final DataCodec customText = new StringDataCodec("text/plain", "text:");

    assertSame(
        customOctetSecond,
        DataCodec.getInstance(
            List.of(customOctetFirst, customText, customOctetSecond), "application/octet-stream"));
    assertThrows(
        IllegalArgumentException.class,
        () -> DataCodec.getInstance(List.of(customText), "application/unknown"));

    final Map<String, DataCodec> merged =
        DataCodec.withDefaults(List.of(customOctetSecond, customText));
    assertSame(customOctetSecond, merged.get("application/octet-stream"));
    assertSame(customText, merged.get("text/plain"));
    assertThrows(
        UnsupportedOperationException.class, () -> merged.put("application/x-fail", customText));
  }

  @Test
  void defaultsReturnJdkCodecForOctetStream() {
    final DataCodec defaultJdk =
        DataCodec.getInstance(DataCodec.defaults(), "application/octet-stream");
    assertEquals(JdkCodec.class, defaultJdk.getClass());
  }

  @Test
  void decoderDefaultsAndCreateWorkWithoutRegistry() {
    final ServiceMessageDataDecoder defaultsDecoder = ServiceMessageDataDecoder.defaults();
    assertNotNull(defaultsDecoder);
    assertNotNull(ServiceMessageDataDecoder.create(Collections.emptyList()));
    assertNotNull(new ServiceCall().dataDecoder());

    final ServiceMessage message = ServiceMessage.builder().data("raw").build();
    assertSame(message, defaultsDecoder.decodeData(message, String.class));
    assertSame(message, defaultsDecoder.copyData(message, String.class));
  }

  private static final class StringDataCodec implements DataCodec {

    private final String contentType;
    private final String prefix;

    private StringDataCodec(String contentType, String prefix) {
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
      return new String(new ByteArrayInputStream(stream.readAllBytes()).readAllBytes(), StandardCharsets.UTF_8);
    }
  }
}
