package io.siggi.simplewebsocket;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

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
    private volatile SSLSocketFactory sslSocketFactory = null;
    private volatile int connectTimeout = 15000;
    private volatile int handshakeTimeout = 15000;
    private volatile Proxy proxy = null;
    private volatile String proxyAuthorization = null;
    private volatile int maxRedirects = 0;
    private volatile boolean hostnameVerification = true;

    public WebSocketConnector() {
    }

    /**
     * @return the connect timeout in milliseconds
     * @see #setConnectTimeout(int)
     */
    public int getConnectTimeout() {
        return connectTimeout;
    }

    /**
     * Set how long to wait for the TCP connection to the server (or proxy) to be established. Defaults to 15
     * seconds.
     *
     * @param timeoutMillis the timeout in milliseconds, 0 to wait as long as the operating system allows
     * @return this
     */
    public WebSocketConnector setConnectTimeout(int timeoutMillis) {
        if (timeoutMillis < 0) throw new IllegalArgumentException("timeoutMillis must not be negative");
        this.connectTimeout = timeoutMillis;
        return this;
    }

    /**
     * @return the handshake timeout in milliseconds
     * @see #setHandshakeTimeout(int)
     */
    public int getHandshakeTimeout() {
        return handshakeTimeout;
    }

    /**
     * Set the deadline for a connection attempt: connecting, the proxy, TLS and the WebSocket handshake. Defaults to
     * 15 seconds. A server that sends its response very slowly can't make it take longer. When following redirects,
     * each new attempt gets its own deadline.
     *
     * @param timeoutMillis the timeout in milliseconds, 0 for no deadline
     * @return this
     */
    public WebSocketConnector setHandshakeTimeout(int timeoutMillis) {
        if (timeoutMillis < 0) throw new IllegalArgumentException("timeoutMillis must not be negative");
        this.handshakeTimeout = timeoutMillis;
        return this;
    }

    /**
     * @return the proxy, or null to connect directly
     * @see #setProxy(Proxy)
     */
    public Proxy getProxy() {
        return proxy;
    }

    /**
     * Connect through a proxy: an HTTP proxy (using CONNECT, which works for both ws and wss) or a SOCKS proxy. For
     * example {@code new Proxy(Proxy.Type.HTTP, new InetSocketAddress("proxy.example.com", 3128))}. The proxy
     * resolves the server's host name.
     *
     * @param proxy the proxy, or null (or {@link Proxy#NO_PROXY}) to connect directly
     * @return this
     */
    public WebSocketConnector setProxy(Proxy proxy) {
        this.proxy = proxy == null || proxy.type() == Proxy.Type.DIRECT ? null : proxy;
        return this;
    }

    /**
     * @return the Proxy-Authorization header value for HTTP proxies, or null
     * @see #setProxyAuthorization(String)
     */
    public String getProxyAuthorization() {
        return proxyAuthorization;
    }

    /**
     * Set the Proxy-Authorization header sent to an HTTP proxy, for example
     * {@code "Basic " + Base64.getEncoder().encodeToString("user:password".getBytes(StandardCharsets.UTF_8))}. For
     * SOCKS proxies, use {@link java.net.Authenticator} instead.
     *
     * @param proxyAuthorization the header value, or null
     * @return this
     */
    public WebSocketConnector setProxyAuthorization(String proxyAuthorization) {
        this.proxyAuthorization = proxyAuthorization;
        return this;
    }

    /**
     * @return the maximum number of redirects followed
     * @see #setMaxRedirects(int)
     */
    public int getMaxRedirects() {
        return maxRedirects;
    }

    /**
     * Set how many HTTP redirects (301, 302, 303, 307, 308) to follow during the handshake. Defaults to 0, so a
     * redirect fails the connection, as in browsers. http and https locations are followed as ws and wss. A
     * redirect from wss to ws is refused, and the Authorization and Cookie headers are not sent to a different host.
     *
     * @param maxRedirects the maximum number of redirects, 0 to not follow redirects
     * @return this
     */
    public WebSocketConnector setMaxRedirects(int maxRedirects) {
        if (maxRedirects < 0) throw new IllegalArgumentException("maxRedirects must not be negative");
        this.maxRedirects = maxRedirects;
        return this;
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
        return connect0(uri, requestHeaders, maxRedirects);
    }

    private SimpleWebsocket connect0(URI uri, WebsocketHeaders requestHeaders, int redirectsLeft) throws IOException {
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!scheme.equals("ws") && !scheme.equals("wss"))
            throw new IllegalArgumentException("Scheme must be ws or wss.");
        boolean secure = scheme.equals("wss");
        String host = uri.getHost();
        if (host == null)
            throw new IllegalArgumentException("URI has no host: " + uri);
        int port = uri.getPort();
        int defaultPort = secure ? 443 : 80;
        if (port == -1)
            port = defaultPort;

        // The handshake timeout is a deadline for the whole handshake: when it passes, the socket is closed, which
        // makes whatever is blocked fail.
        AtomicReference<Socket> socketRef = new AtomicReference<>();
        AtomicBoolean timedOut = new AtomicBoolean();
        int timeout = handshakeTimeout;
        ScheduledFuture<?> deadline = timeout <= 0 ? null : SimpleWebsocket.closeTimer().schedule(() -> {
            timedOut.set(true);
            Socket s = socketRef.get();
            if (s != null) {
                try {
                    s.close();
                } catch (IOException ignored) {
                }
            }
        }, timeout, TimeUnit.MILLISECONDS);

        boolean success = false;
        try {
            Socket socket = openSocket(host, port, socketRef);
            socket.setTcpNoDelay(true); // WebSocket messages should go out right away, not wait for more data
            if (timeout > 0) socket.setSoTimeout(timeout);
            if (secure) {
                SSLSocketFactory factory = sslSocketFactory;
                if (factory == null) factory = (SSLSocketFactory) SSLSocketFactory.getDefault();
                SSLSocket sslSocket = (SSLSocket) factory.createSocket(socket, host, port, true);
                socket = sslSocket;
                socketRef.set(sslSocket);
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
            if (statusLine.length < 2 || !statusLine[0].startsWith("HTTP/")) {
                throw new IOException("Not an HTTP response: " + firstLine);
            }
            Map<String, List<String>> headers = SimpleWebsocketUtil.readHeaders(in);
            if (!statusLine[1].equals("101")) {
                String location = SimpleWebsocketUtil.first(headers, "Location");
                if (isRedirect(statusLine[1]) && location != null) {
                    if (redirectsLeft <= 0) {
                        throw new IOException("WebSocket handshake failed: " + firstLine + " to " + location
                                + " (following redirects is off, see setMaxRedirects)");
                    }
                    URI target = redirectTarget(uri, location);
                    socket.close();
                    if (deadline != null) deadline.cancel(false);
                    success = true; // this socket is done with, the redirect makes a new connection
                    return connect0(target, redirectHeaders(uri, target, requestHeaders), redirectsLeft - 1);
                }
                throw new IOException("WebSocket handshake failed: " + firstLine);
            }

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
            if (deadline != null) {
                deadline.cancel(false);
                if (timedOut.get()) throw new SocketTimeoutException("WebSocket handshake timed out");
            }
            SimpleWebsocket ws = new SimpleWebsocket(socket, true);
            applyTo(ws);
            ws.setDeflate(deflate, isCompressingOutgoing());
            ws.setSubprotocol(subprotocol);
            ws.setHandshakeHeaders(SimpleWebsocketUtil.immutableHeaders(headers));
            success = true;
            return ws;
        } catch (IOException e) {
            if (timedOut.get() && !(e instanceof SocketTimeoutException)) {
                SocketTimeoutException timeoutException = new SocketTimeoutException("WebSocket handshake timed out");
                timeoutException.initCause(e);
                throw timeoutException;
            }
            throw e;
        } finally {
            if (deadline != null) deadline.cancel(false);
            if (!success) {
                Socket s = socketRef.get();
                if (s != null) {
                    try {
                        s.close();
                    } catch (Exception e) {
                    }
                }
            }
        }
    }

    /**
     * Open a TCP connection to the server, directly or through the proxy.
     */
    private Socket openSocket(String host, int port, AtomicReference<Socket> socketRef) throws IOException {
        Proxy proxy = this.proxy;
        int timeout = connectTimeout;
        if (proxy != null && proxy.type() == Proxy.Type.SOCKS) {
            Socket socket = new Socket(proxy);
            socketRef.set(socket);
            // Unresolved, so the proxy resolves the host name.
            socket.connect(InetSocketAddress.createUnresolved(unbracket(host), port), timeout);
            return socket;
        }
        Socket socket = new Socket();
        socketRef.set(socket);
        if (proxy != null && proxy.type() == Proxy.Type.HTTP) {
            InetSocketAddress proxyAddress = (InetSocketAddress) proxy.address();
            if (proxyAddress.isUnresolved()) {
                proxyAddress = new InetSocketAddress(proxyAddress.getHostString(), proxyAddress.getPort());
            }
            socket.connect(proxyAddress, timeout);
            String authority = host + ":" + port;
            StringBuilder request = new StringBuilder();
            request.append("CONNECT ").append(authority).append(" HTTP/1.1\r\n");
            request.append("Host: ").append(authority).append("\r\n");
            String authorization = proxyAuthorization;
            if (authorization != null) {
                request.append("Proxy-Authorization: ").append(authorization).append("\r\n");
            }
            request.append("\r\n");
            SimpleWebsocketUtil.write(socket.getOutputStream(), request.toString());
            InputStream in = socket.getInputStream();
            String statusLine = SimpleWebsocketUtil.readLine(in);
            if (statusLine == null) {
                throw new IOException("Proxy closed the connection");
            }
            String[] parts = statusLine.split(" ", 3);
            SimpleWebsocketUtil.readHeaders(in);
            if (parts.length < 2 || !parts[0].startsWith("HTTP/") || !parts[1].startsWith("2")) {
                throw new IOException("Proxy refused to connect to " + authority + ": " + statusLine);
            }
            return socket;
        }
        socket.connect(new InetSocketAddress(unbracket(host), port), timeout);
        return socket;
    }

    /**
     * IPv6 literals come with brackets from URI.getHost(), which InetSocketAddress doesn't want.
     */
    private static String unbracket(String host) {
        return host.startsWith("[") && host.endsWith("]") ? host.substring(1, host.length() - 1) : host;
    }

    private static boolean isRedirect(String status) {
        return status.equals("301") || status.equals("302") || status.equals("303") || status.equals("307")
                || status.equals("308");
    }

    private static URI redirectTarget(URI from, String location) throws IOException {
        URI target;
        try {
            target = from.resolve(new URI(location.trim()));
        } catch (Exception e) {
            throw new IOException("Invalid redirect location: " + location);
        }
        String scheme = target.getScheme() == null ? "" : target.getScheme().toLowerCase(Locale.ROOT);
        String newScheme;
        switch (scheme) {
            case "ws":
            case "http":
                newScheme = "ws";
                break;
            case "wss":
            case "https":
                newScheme = "wss";
                break;
            default:
                throw new IOException("Unsupported redirect location: " + location);
        }
        if (newScheme.equals("ws") && from.getScheme().equalsIgnoreCase("wss")) {
            throw new IOException("Refusing to follow a redirect from wss to unencrypted ws: " + location);
        }
        // Swap the scheme in the string: the multi-argument URI constructors would encode the % in the path again.
        return URI.create(newScheme + target.toString().substring(scheme.length()));
    }

    /**
     * The headers for the redirected request: credentials are not sent to a different server.
     */
    private static WebsocketHeaders redirectHeaders(URI from, URI to, WebsocketHeaders headers) {
        boolean sameServer = from.getHost().equalsIgnoreCase(to.getHost()) && effectivePort(from) == effectivePort(to);
        if (sameServer) return headers;
        WebsocketHeaders filtered = new WebsocketHeaders();
        for (Map.Entry<String, List<String>> entry : headers.getHeaders().entrySet()) {
            String name = entry.getKey();
            if (name.equalsIgnoreCase("Authorization") || name.equalsIgnoreCase("Cookie")) continue;
            filtered.getHeaders().put(name, new ArrayList<>(entry.getValue()));
        }
        return filtered;
    }

    private static int effectivePort(URI uri) {
        if (uri.getPort() != -1) return uri.getPort();
        return uri.getScheme().equalsIgnoreCase("wss") ? 443 : 80;
    }
}
