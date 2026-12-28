package io.scalecube.services.transport.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class JdkHeadersCodecTest {

  private final HeadersCodec codec = new JdkCodec();

  @ParameterizedTest
  @MethodSource("provider")
  void test(Map<String, String> headers) throws IOException {
    Map<String, String> decoded = writeAndRead(headers);
    assertEquals(headers, decoded);
  }

  static Stream<Map<String, String>> provider() {
    Map<String, String> sampleMap = new HashMap<>();
    sampleMap.put("header", "value");
    sampleMap.put("test", "3");

    return Stream.of(
        sampleMap,
        Collections.singletonMap("header", String.valueOf(Integer.MAX_VALUE)),
        Collections.emptyMap(),
        Collections.singletonMap("", ""),
        Collections.singletonMap("header", ""),
        Collections.singletonMap("", "value"));
  }

  @ParameterizedTest
  @MethodSource("malformedProvider")
  void testMalformed(int[] ints) {
    final var buffer = ByteBuffer.allocate(ints.length * Integer.BYTES);
    for (int i : ints) {
      buffer.putInt(i);
    }
    assertThrows(
        IOException.class, () -> codec.decode(new ByteArrayInputStream(buffer.array())));
  }

  static Stream<int[]> malformedProvider() {
    return Stream.of(
        new int[] {-1}, // number of headers is negative
        new int[] {Integer.MAX_VALUE}, // no headers
        new int[] {1, -1}, // name length is negative
        new int[] {1, Integer.MAX_VALUE}, // no name
        new int[] {1, Integer.MAX_VALUE, 0}, // name is truncated
        new int[] {1, 0, Integer.MAX_VALUE}); // no value
  }

  private Map<String, String> writeAndRead(Map<String, String> headers) throws IOException {
    try (ByteArrayOutputStream os = new ByteArrayOutputStream()) {
      codec.encode(os, headers);
      byte[] bytes = os.toByteArray();
      try (ByteArrayInputStream is = new ByteArrayInputStream(bytes)) {
        return codec.decode(is);
      }
    }
  }
}
