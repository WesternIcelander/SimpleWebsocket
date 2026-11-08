package io.siggi.simplewebsocket;

import io.siggi.http.HTTPRequest;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.function.Predicate;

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
 * <h2>Origin checking</h2>
 * Browsers let any website open a WebSocket to any server, sending the user's cookies along. If your server relies on
 * cookies for authentication, a malicious page could connect as the user (cross-site WebSocket hijacking). Browsers
 * send the page's origin in the Origin header, which can be checked with {@link #setRequireSameOrigin(boolean)},
 * {@link #setAllowedOrigins(String...)} or {@link #setOriginChecker(Predicate)}. By default every origin is allowed.
 * <p>
 * Configure an instance before sharing it between threads.
 */
public class WebSocketAcceptor extends WebSocketSettings<WebSocketAcceptor> {
    private volatile boolean requireSameOrigin = false;
    private volatile List<String> allowedOrigins = Collections.emptyList();
    private volatile Predicate<String> originChecker = null;
    private volatile boolean allowMissingOrigin = true;

    public WebSocketAcceptor() {
    }

    /**
     * @return true if the Origin's host must match the Host header
     * @see #setRequireSameOrigin(boolean)
     */
    public boolean isRequiringSameOrigin() {
        return requireSameOrigin;
    }

    /**
     * Only accept browsers on pages whose origin has the same host name as the request: the host of the Origin
     * header must equal the host of the Host header (or of X-Forwarded-Host, set by reverse proxies). Scheme and port
     * are not compared. Combines with {@link #setAllowedOrigins(String...)} and {@link #setOriginChecker(Predicate)}:
     * an origin allowed by any of them is accepted.
     *
     * @param requireSameOrigin true to require a matching host
     * @return this
     */
    public WebSocketAcceptor setRequireSameOrigin(boolean requireSameOrigin) {
        this.requireSameOrigin = requireSameOrigin;
        return this;
    }

    /**
     * @return the allowed origins, normalized
     * @see #setAllowedOrigins(String...)
     */
    public List<String> getAllowedOrigins() {
        return allowedOrigins;
    }

    /**
     * Only accept browsers on pages with one of these origins, such as {@code "https://example.com"} or
     * {@code "http://localhost:8080"}. Compared case-insensitively, default ports and a trailing slash are ignored.
     * Combines with the other origin checks: an origin allowed by any of them is accepted.
     *
     * @param origins the allowed origins
     * @return this
     */
    public WebSocketAcceptor setAllowedOrigins(String... origins) {
        List<String> list = new ArrayList<>();
        for (String origin : origins) {
            list.add(normalizeOrigin(origin));
        }
        this.allowedOrigins = Collections.unmodifiableList(list);
        return this;
    }

    /**
     * @return the custom origin check, or null
     * @see #setOriginChecker(Predicate)
     */
    public Predicate<String> getOriginChecker() {
        return originChecker;
    }

    /**
     * Accept origins for which the predicate returns true. It receives the Origin header as sent by the browser.
     * Combines with the other origin checks: an origin allowed by any of them is accepted.
     *
     * @param originChecker the check, or null to remove it
     * @return this
     */
    public WebSocketAcceptor setOriginChecker(Predicate<String> originChecker) {
        this.originChecker = originChecker;
        return this;
    }

    /**
     * @return true if requests without an Origin header are accepted when origin checking is enabled
     * @see #setAllowMissingOrigin(boolean)
     */
    public boolean isAllowingMissingOrigin() {
        return allowMissingOrigin;
    }

    /**
     * Set whether to accept requests without an Origin header when origin checking is enabled. Browsers always send
     * it, other clients usually don't, so these requests can't come from a page in a browser. Defaults to true.
     *
     * @param allowMissingOrigin true to accept requests without an Origin header
     * @return this
     */
    public WebSocketAcceptor setAllowMissingOrigin(boolean allowMissingOrigin) {
        this.allowMissingOrigin = allowMissingOrigin;
        return this;
    }

    /**
     * Check the request's Origin header against the origin settings.
     *
     * @param request the request
     * @return true if the origin is allowed
     */
    public boolean isOriginAllowed(HTTPRequest request) {
        boolean sameOrigin = requireSameOrigin;
        List<String> allowed = allowedOrigins;
        Predicate<String> checker = originChecker;
        if (!sameOrigin && allowed.isEmpty() && checker == null) {
            return true; // origin checking is not enabled
        }
        String origin = request.getHeader("Origin");
        if (origin == null) {
            return allowMissingOrigin;
        }
        origin = origin.trim();
        if (sameOrigin) {
            String originHost = originHost(origin);
            if (originHost != null) {
                String forwardedHost = request.getHeader("X-Forwarded-Host");
                if (forwardedHost != null && forwardedHost.contains(",")) {
                    forwardedHost = forwardedHost.substring(0, forwardedHost.indexOf(','));
                }
                if (originHost.equals(hostWithoutPort(request.getHeader("Host")))
                        || originHost.equals(hostWithoutPort(forwardedHost))) {
                    return true;
                }
            }
        }
        if (!allowed.isEmpty() && allowed.contains(normalizeOrigin(origin))) {
            return true;
        }
        return checker != null && checker.test(origin);
    }

    /**
     * @return the lowercase host of an origin like https://example.com:8443, or null if it can't be parsed
     */
    private static String originHost(String origin) {
        try {
            String host = new URI(origin).getHost();
            return host == null ? null : host.toLowerCase(Locale.ROOT);
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * @return the lowercase host of a Host header value like example.com:8080 or [::1]:8080, or null
     */
    private static String hostWithoutPort(String host) {
        if (host == null) return null;
        host = host.trim().toLowerCase(Locale.ROOT);
        if (host.startsWith("[")) {
            int end = host.indexOf(']');
            return end < 0 ? null : host.substring(0, end + 1);
        }
        int colon = host.indexOf(':');
        return colon < 0 ? host : host.substring(0, colon);
    }

    private static String normalizeOrigin(String origin) {
        String o = origin.trim().toLowerCase(Locale.ROOT);
        while (o.endsWith("/")) o = o.substring(0, o.length() - 1);
        if (o.startsWith("https://") && o.endsWith(":443")) o = o.substring(0, o.length() - 4);
        if (o.startsWith("http://") && o.endsWith(":80")) o = o.substring(0, o.length() - 3);
        return o;
    }

    /**
     * Accept a WebSocket upgrade request. If the client asks for a WebSocket version other than 13, a 426 Upgrade
     * Required response listing version 13 is sent, and an IOException is thrown.
     *
     * @param request the HTTP request
     * @return the WebSocket
     * @throws IOException if the request is not a WebSocket request, asks for an unsupported version, comes from an
     *                     origin that isn't allowed (after a 403 Forbidden response), or the connection could not be
     *                     upgraded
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
        if (!isOriginAllowed(request)) {
            try {
                request.response.setHeader("403 Forbidden");
                request.response.contentLength(0);
                request.response.sendHeaders();
            } catch (IOException | RuntimeException ignored) {
            }
            throw new IOException("WebSocket origin not allowed: " + request.getHeader("Origin"));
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
