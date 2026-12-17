package io.scalecube.services.transport.api;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Type;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

public interface DataCodec {

  /**
   * Returns an unmodifiable view of the default {@link DataCodec} implementations discovered via
   * {@link java.util.ServiceLoader}.
   *
   * @return unmodifiable collection of default data codecs
   */
  static Collection<DataCodec> defaults() {
    return DefaultDataCodecs.VALUES;
  }

  /**
   * Returns the {@link DataCodec} for {@code contentType} from the given {@code dataCodecs}. If
   * multiple codecs in {@code dataCodecs} share the same content type, the last one wins.
   *
   * @param dataCodecs data codecs to search (required)
   * @param contentType content type (required)
   * @return matching {@link DataCodec}
   * @throws IllegalArgumentException if no codec matches {@code contentType}
   */
  static DataCodec getInstance(Collection<DataCodec> dataCodecs, String contentType) {
    Objects.requireNonNull(dataCodecs, "[getInstance] dataCodecs");
    Objects.requireNonNull(contentType, "[getInstance] contentType");
    DataCodec found = null;
    for (DataCodec dataCodec : dataCodecs) {
      Objects.requireNonNull(dataCodec, "[getInstance] dataCodec");
      if (contentType.equals(dataCodec.contentType())) {
        found = dataCodec;
      }
    }
    if (found == null) {
      throw new IllegalArgumentException(
          "[getInstance] dataCodec not found for '" + contentType + "'");
    }
    return found;
  }

  /**
   * Merges {@code dataCodecs} on top of {@link #defaults()} keyed by {@link #contentType()}. If
   * multiple codecs in {@code dataCodecs} share the same content type, the last one wins.
   *
   * @param dataCodecs override codecs (optional; null returns defaults)
   * @return unmodifiable map of content type to {@link DataCodec}
   */
  static Map<String, DataCodec> withDefaults(Collection<DataCodec> dataCodecs) {
    if (dataCodecs == null || dataCodecs.isEmpty()) {
      return DefaultDataCodecs.BY_CONTENT_TYPE;
    }
    final Map<String, DataCodec> merged = new LinkedHashMap<>(DefaultDataCodecs.BY_CONTENT_TYPE);
    for (DataCodec dataCodec : dataCodecs) {
      Objects.requireNonNull(dataCodec, "dataCodec");
      final String contentType = Objects.requireNonNull(dataCodec.contentType(), "contentType");
      merged.put(contentType, dataCodec);
    }
    return Collections.unmodifiableMap(merged);
  }

  String contentType();

  void encode(OutputStream stream, Object value) throws IOException;

  Object decode(InputStream stream, Type type) throws IOException;
}
