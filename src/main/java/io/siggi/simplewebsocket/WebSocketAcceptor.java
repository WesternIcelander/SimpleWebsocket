package io.siggi.simplewebsocket;

import io.siggi.http.HTTPRequest;

import java.io.IOException;
import java.util.List;

/**
 * Accepts WebSocket connections on the server side, applying the same settings to every connection.
 * <p>
 * Create one, configure it, and call {@link #accept(HTTPRequest)} from your request handler:
 * <pre>{@code
 * WebSocketAcceptor acceptor = new WebSocketAcceptor().setMaxMessageSize(65536);
 * ...
 * if (SimpleWebsocket.isWebsocketRequest(request)) {
 *     SimpleWebsocket ws = acceptor.accept(request);
 * }
 * }</pre>
 * Configure an instance before sharing it between threads.
 */
public class WebSocketAcceptor extends WebSocketSettings<WebSocketAcceptor> {

    public WebSocketAcceptor() {
    }

    /**
     * Accept a WebSocket upgrade request. If the client asks for a WebSocket version other than 13, a 426 Upgrade
     * Required response listing version 13 is sent, and an IOException is thrown.
     *
     * @param request the HTTP request
     * @return the WebSocket
     * @throws IOException if the request is not a WebSocket request, asks for an unsupported version, or the
     *                     connection could not be upgraded
     */
    public SimpleWebsocket accept(HTTPRequest request) throws IOException {
        if (!SimpleWebsocketUtil.isWebsocketRequest(request))
            throw new IOException("Not a Websocket request.");
        String version = request.getHeader("Sec-WebSocket-Version");
        if (version == null || !version.trim().equals("13")) {
            // Tell the client which version we support, so it can retry with that one.
            try {
                request.response.setHeader("426 Upgrade Required");
                request.response.setHeader("Sec-WebSocket-Version", "13");
                request.response.contentLength(0);
                request.response.sendHeaders();
            } catch (IOException | RuntimeException ignored) {
                // Headers already sent, or the connection is gone. Nothing more to do.
            }
            throw new IOException("Unsupported WebSocket version: " + version);
        }
        String webSocketKey = request.getHeader("Sec-WebSocket-Key");

        request.response.setHeader("Sec-WebSocket-Accept", Util.generateExpectedResponse(webSocketKey));

        String subprotocol = selectSubprotocol(request.getHeaders("Sec-WebSocket-Protocol"));
        if (subprotocol != null) {
            request.response.setHeader("Sec-WebSocket-Protocol", subprotocol);
        }

        PerMessageDeflate deflate = negotiateCompression()
                ? PerMessageDeflate.negotiateServer(request.getHeaders("Sec-WebSocket-Extensions"))
                : null;
        if (deflate != null) {
            request.response.setHeader("Sec-WebSocket-Extensions", deflate.responseHeader);
        }

        SimpleWebsocket ws = new SimpleWebsocket(request.response.upgradeConnection("websocket"), false);
        applyTo(ws);
        ws.setDeflate(deflate, isCompressingOutgoing());
        ws.setSubprotocol(subprotocol);
        ws.setHandshakeHeaders(SimpleWebsocketUtil.immutableHeaders(request.headers()));
        return ws;
    }

    /**
     * @return the first of our subprotocols that the client offered, or null
     */
    private String selectSubprotocol(List<String> headerValues) {
        List<String> supported = getSubprotocols();
        if (headerValues == null || supported.isEmpty()) return null;
        List<String> offered = SimpleWebsocketUtil.splitList(headerValues);
        for (String protocol : supported) {
            if (offered.contains(protocol)) return protocol;
        }
        return null;
    }
}
