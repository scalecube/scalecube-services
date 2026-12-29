package io.scalecube.services.transport.api;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;

final class DefaultDataCodecs {

  static final Map<String, DataCodec> BY_CONTENT_TYPE = loadDefaults();
  static final Collection<DataCodec> VALUES = List.copyOf(BY_CONTENT_TYPE.values());

  private DefaultDataCodecs() {
    // Do not instantiate
  }

  private static Map<String, DataCodec> loadDefaults() {
    final Map<String, DataCodec> map = new LinkedHashMap<>();
    for (DataCodec codec : ServiceLoader.load(DataCodec.class)) {
      final String contentType = Objects.requireNonNull(codec.contentType(), "codec.contentType");
      final DataCodec previous = map.putIfAbsent(contentType, codec);
      if (previous != null) {
        throw new IllegalStateException(
            "Duplicate default DataCodec for contentType '"
                + contentType
                + "': "
                + previous
                + " and "
                + codec);
      }
    }
    return Collections.unmodifiableMap(map);
  }
}
