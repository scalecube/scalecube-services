package io.scalecube.services.transport.api;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.lang.reflect.Type;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Map.Entry;

public class JdkCodec implements DataCodec, HeadersCodec {

  @Override
  public String contentType() {
    return "application/octet-stream";
  }

  /**
   * Uses Jdk Object Serialization.
   *
   * <p>{@inheritDoc}
   */
  @Override
  public void encode(OutputStream stream, Object value) throws IOException {
    try (ObjectOutputStream oos = new ObjectOutputStream(stream)) {
      oos.writeObject(value);
      oos.flush();
    }
  }

  @Override
  public void encode(OutputStream stream, Map<String, String> headers) throws IOException {
    if (headers.isEmpty()) {
      return;
    }
    writeInt(stream, headers.size());
    for (Entry<String, String> header : headers.entrySet()) {
      byte[] nameBytes = header.getKey().getBytes(UTF_8);
      writeInt(stream, nameBytes.length);
      stream.write(nameBytes);
      byte[] valueBytes = header.getValue().getBytes(UTF_8);
      writeInt(stream, valueBytes.length);
      stream.write(valueBytes);
    }
  }

  /**
   * Uses Jdk Object Serialization.
   *
   * <p>{@inheritDoc}
   */
  @Override
  public Object decode(InputStream stream, Type type) throws IOException {
    try (ObjectInputStream is = new ObjectInputStream(stream)) {
      return is.readObject();
    } catch (ClassNotFoundException e) {
      throw new IOException(e.getMessage(), e);
    }
  }

  @Override
  public Map<String, String> decode(InputStream stream) throws IOException {
    if (stream.available() < 1) {
      return Collections.emptyMap();
    }
    final var in = new DataInputStream(stream);
    int size = in.readInt();
    if (size < 0) {
      throw new IOException("Wrong number of headers: " + size);
    }
    // size and lengths come from the peer: never allocate by them, only by the bytes received
    final var headers = new HashMap<String, String>();
    for (int i = 0; i < size; i++) {
      final var name = readString(in);
      final var value = readString(in);
      headers.put(name, value);
    }
    return headers;
  }

  private void writeInt(OutputStream stream, int number) throws IOException {
    for (int i = Integer.BYTES - 1; i >= 0; i--) {
      stream.write(number >>> i * Byte.SIZE);
    }
  }

  private static String readString(DataInputStream in) throws IOException {
    final var length = in.readInt();
    if (length < 0) {
      throw new IOException("Wrong header length: " + length);
    }
    final var bytes = in.readNBytes(length);
    if (bytes.length < length) {
      throw new EOFException("Header is truncated: " + bytes.length + " of " + length + " bytes");
    }
    return new String(bytes, UTF_8);
  }
}
