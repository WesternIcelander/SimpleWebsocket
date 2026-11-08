package io.siggi.simplewebsocket;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.util.List;
import java.util.Map;

/**
 * Opens client WebSocket connections, applying the same settings to every connection. An instance can be used for
 * any number of connections:
 * <pre>{@code
 * WebSocketConnector connector = new WebSocketConnector().setMaxMessageSize(65536);
 * SimpleWebsocket ws = connector.connect(URI.create("wss://example.com/socket"));
 * }</pre>
 * Configure an instance before sharing it between threads.
 */
public class WebSocketConnector extends WebSocketSettings<WebSocketConnector> {
    private static final int HANDSHAKE_TIMEOUT = 15000;

    private volatile SSLSocketFactory sslSocketFactory = null;
    private volatile boolean hostnameVerification = true;

    public WebSocketConnector() {
    }

    /**
     * @return the socket factory used for wss connections, or null for the JVM default
     * @see #setSslSocketFactory(SSLSocketFactory)
     */
    public SSLSocketFactory getSslSocketFactory() {
        return sslSocketFactory;
    }

    /**
     * Set the socket factory for wss connections, for example to trust a self-signed certificate during development,
     * use a custom trust store, or present a client certificate. Defaults to the JVM's default factory.
     *
     * @param sslSocketFactory the factory, or null for the JVM default
     * @return this
     */
    public WebSocketConnector setSslSocketFactory(SSLSocketFactory sslSocketFactory) {
        this.sslSocketFactory = sslSocketFactory;
        return this;
    }

    /**
     * Use the socket factory of an SSLContext for wss connections. See {@link #setSslSocketFactory(SSLSocketFactory)}.
     *
     * @param sslContext the context, or null for the JVM default
     * @return this
     */
    public WebSocketConnector setSslContext(SSLContext sslContext) {
        return setSslSocketFactory(sslContext == null ? null : sslContext.getSocketFactory());
    }

    /**
     * @return true if the server's certificate must be valid for the host connected to
     * @see #setHostnameVerification(boolean)
     */
    public boolean isHostnameVerification() {
        return hostnameVerification;
    }

    /**
     * Set whether to check that the server's certificate is valid for the host in the URI. Defaults to true. Only
     * turn this off for testing: without it, anyone with any trusted certificate can impersonate the server.
     *
     * @param hostnameVerification true to verify the host name
     * @return this
     */
    public WebSocketConnector setHostnameVerification(boolean hostnameVerification) {
        this.hostnameVerification = hostnameVerification;
        return this;
    }

    /**
     * Connect to a WebSocket server.
     *
     * @param uri the URI, with scheme ws or wss
     * @return the WebSocket
     * @throws IOException if the connection or handshake fails
     */
    public SimpleWebsocket connect(URI uri) throws IOException {
        return connect(uri, null);
    }

    /**
     * Connect to a WebSocket server, sending extra headers with the handshake request.
     *
     * @param uri            the URI, with scheme ws or wss
     * @param requestHeaders the headers to send, or null
     * @return the WebSocket
     * @throws IOException if the connection or handshake fails
     */
    public SimpleWebsocket connect(URI uri, WebsocketHeaders requestHeaders) throws IOException {
        if (requestHeaders == null) requestHeaders = new WebsocketHeaders();
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase();
        if (!scheme.equals("ws") && !scheme.equals("wss"))
            throw new IllegalArgumentException("Scheme must be ws or wss.");
        boolean secure = scheme.equals("wss");
        String host = uri.getHost();
        int port = uri.getPort();
        int defaultPort = secure ? 443 : 80;
        if (port == -1)
            port = defaultPort;

        Socket socket = new Socket();

        boolean success = false;
        try {
            socket.connect(new InetSocketAddress(host, port), HANDSHAKE_TIMEOUT);
            socket.setTcpNoDelay(true); // WebSocket messages should go out right away, not wait for more data
            socket.setSoTimeout(HANDSHAKE_TIMEOUT);
            if (secure) {
                SSLSocketFactory factory = sslSocketFactory;
                if (factory == null) factory = (SSLSocketFactory) SSLSocketFactory.getDefault();
                SSLSocket sslSocket = (SSLSocket) factory.createSocket(socket, host, port, true);
                socket = sslSocket;
                if (hostnameVerification) {
                    // SSLSocket only checks the certificate chain, not that the certificate is for this host.
                    SSLParameters parameters = sslSocket.getSSLParameters();
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    sslSocket.setSSLParameters(parameters);
                }
                sslSocket.startHandshake();
            }

            InputStream in = socket.getInputStream();
            OutputStream out = socket.getOutputStream();

            String nonce = Util.generateNonce();
            String expectedResponse = Util.generateExpectedResponse(nonce);

            // Keep the path and query exactly as given (still percent-encoded), drop the fragment.
            String requestPath = uri.getRawPath();
            if (requestPath == null || requestPath.isEmpty()) requestPath = "/";
            if (uri.getRawQuery() != null) requestPath += "?" + uri.getRawQuery();

            StringBuilder request = new StringBuilder();
            request.append("GET ").append(requestPath).append(" HTTP/1.1\r\n");
            request.append("Host: ").append(host).append(port == defaultPort ? "" : (":" + port)).append("\r\n");
            request.append("Sec-WebSocket-Key: ").append(nonce).append("\r\n");
            request.append("Sec-WebSocket-Version: 13\r\n");
            List<String> subprotocols = getSubprotocols();
            if (!subprotocols.isEmpty()) {
                request.append("Sec-WebSocket-Protocol: ").append(String.join(", ", subprotocols)).append("\r\n");
            }
            boolean offerCompression = negotiateCompression();
            if (offerCompression) {
                request.append("Sec-WebSocket-Extensions: ").append(PerMessageDeflate.CLIENT_OFFER).append("\r\n");
            }
            for (Map.Entry<String, List<String>> entry : requestHeaders.getHeaders().entrySet()) {
                for (String value : entry.getValue()) {
                    request.append(entry.getKey()).append(": ").append(value).append("\r\n");
                }
            }
            request.append("\r\n");
            SimpleWebsocketUtil.write(out, request.toString());

            String firstLine = SimpleWebsocketUtil.readLine(in);
            if (firstLine == null) {
                throw new IOException("Connection closed during WebSocket handshake");
            }
            String[] statusLine = firstLine.split(" ", 3);
            if (statusLine.length < 2 || !statusLine[0].startsWith("HTTP/") || !statusLine[1].equals("101")) {
                throw new IOException("Server does not support WebSocket");
            }
            Map<String, List<String>> headers = SimpleWebsocketUtil.readHeaders(in);

            String response = SimpleWebsocketUtil.first(headers, "Sec-WebSocket-Accept");
            if (!expectedResponse.equals(response)
                    || !SimpleWebsocketUtil.hasToken(SimpleWebsocketUtil.first(headers, "Upgrade"), "websocket")
                    || !SimpleWebsocketUtil.hasToken(SimpleWebsocketUtil.first(headers, "Connection"), "Upgrade")) {
                throw new IOException("Server does not support WebSocket");
            }
            List<String> protocolHeaders = headers.get("Sec-WebSocket-Protocol");
            String subprotocol = null;
            if (protocolHeaders != null) {
                subprotocol = String.join(",", protocolHeaders).trim();
                if (!subprotocols.contains(subprotocol)) {
                    throw new IOException("Server selected a subprotocol that wasn't offered: " + subprotocol);
                }
            }
            List<String> extensions = headers.get("Sec-WebSocket-Extensions");
            PerMessageDeflate deflate = null;
            if (extensions != null && !SimpleWebsocketUtil.splitList(extensions).isEmpty()) {
                if (!offerCompression) {
                    throw new IOException("Server accepted an extension that wasn't offered: " + extensions);
                }
                deflate = PerMessageDeflate.negotiateClient(extensions);
            }
            SimpleWebsocket ws = new SimpleWebsocket(socket, true);
            applyTo(ws);
            ws.setDeflate(deflate, isCompressingOutgoing());
            ws.setSubprotocol(subprotocol);
            ws.setHandshakeHeaders(SimpleWebsocketUtil.immutableHeaders(headers));
            success = true;
            return ws;
        } finally {
            if (!success) {
                try {
                    socket.close();
                } catch (Exception e) {
                }
            }
        }
    }
}
