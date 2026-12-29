package io.scalecube.services.gateway.http;

import io.netty.buffer.ByteBuf;
import io.scalecube.services.api.ServiceMessage;
import reactor.netty.http.server.HttpServerRequest;
import reactor.netty.http.server.HttpServerResponse;

/**
 * Hooks for requests and responses of the HTTP gateway.
 *
 * <p>For a file upload {@link #mapMessage} and {@link #onRequest} are called once, before the file
 * is sent to the service. The file itself is not passed to them: the content and the message data
 * are empty, and the message has the {@link ServiceMessage#HEADER_UPLOAD_FILENAME} header.
 */
public interface HttpGatewayMessageHandler {

  HttpGatewayMessageHandler DEFAULT_INSTANCE = new HttpGatewayMessageHandler() {};

  default ServiceMessage mapMessage(HttpServerRequest request, ServiceMessage message) {
    return message;
  }

  default void onRequest(HttpServerRequest request, ByteBuf content, ServiceMessage message) {}

  default void onResponse(HttpServerResponse response, ByteBuf content, ServiceMessage message) {}

  default void onError(HttpServerResponse response, ByteBuf content, ServiceMessage message) {}
}
