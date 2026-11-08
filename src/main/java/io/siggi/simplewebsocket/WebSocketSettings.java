package io.siggi.simplewebsocket;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Settings shared by {@link WebSocketAcceptor} and {@link WebSocketConnector}, applied to every connection they
 * create. Each connection can still be changed afterwards through its own setters.
 * <p>
 * Configure an instance before sharing it between threads. Settings are read each time a connection is made.
 *
 * @param <T> the subclass, so the setters can be chained
 */
public abstract class WebSocketSettings<T extends WebSocketSettings<T>> {
    private volatile long maxPayloadLength = 16384L;
    private volatile long maxMessageSize = 1048576L;
    private volatile int readTimeout = 15000;
    private volatile int writeTimeout = 15000;
    private volatile long maxQueuedBytes = 16L * 1024L * 1024L;
    private volatile boolean handleIncomingPingsAutomatically = true;
    private volatile long pingInterval = 5000L;
    private volatile boolean allowIncomingCompression = true;
    private volatile boolean compressOutgoing = false;
    private volatile List<String> subprotocols = Collections.emptyList();

    WebSocketSettings() {
    }

    @SuppressWarnings("unchecked")
    final T self() {
        return (T) this;
    }

    /**
     * @return the maximum payload length of a single incoming frame
     * @see SimpleWebsocket#setMaxPayloadLength(long)
     */
    public long getMaxPayloadLength() {
        return maxPayloadLength;
    }

    /**
     * Set the maximum payload length of a single incoming frame. Defaults to 16 KiB. Browsers send every message as a
     * single frame, so this also limits the size of messages from a browser, whatever
     * {@link #setMaxMessageSize(long)} allows.
     *
     * @param maxPayloadLength the maximum frame payload length in bytes
     * @return this
     * @see SimpleWebsocket#setMaxPayloadLength(long)
     */
    public T setMaxPayloadLength(long maxPayloadLength) {
        if (maxPayloadLength < 0L) throw new IllegalArgumentException("maxPayloadLength must not be negative");
        this.maxPayloadLength = Math.min(maxPayloadLength, SimpleWebsocket.MAX_SIZE_LIMIT);
        return self();
    }

    /**
     * @return the maximum size of an incoming message
     * @see SimpleWebsocket#setMaxMessageSize(long)
     */
    public long getMaxMessageSize() {
        return maxMessageSize;
    }

    /**
     * Set the maximum size of an incoming message, after reassembling its fragments. Defaults to 1 MiB. Each frame is
     * also limited by {@link #setMaxPayloadLength(long)} (16 KiB by default), and browsers send every message as a
     * single frame, so to accept larger messages from a browser, raise both.
     *
     * @param maxMessageSize the maximum message size in bytes
     * @return this
     * @see SimpleWebsocket#setMaxMessageSize(long)
     */
    public T setMaxMessageSize(long maxMessageSize) {
        if (maxMessageSize < 0L) throw new IllegalArgumentException("maxMessageSize must not be negative");
        this.maxMessageSize = Math.min(maxMessageSize, SimpleWebsocket.MAX_SIZE_LIMIT);
        return self();
    }

    /**
     * @return the read timeout in milliseconds
     * @see SimpleWebsocket#setReadTimeout(int)
     */
    public int getReadTimeout() {
        return readTimeout;
    }

    /**
     * Set the read timeout of the connection, after the handshake. Defaults to 15 seconds.
     *
     * @param timeoutMillis the read timeout in milliseconds, 0 to never time out
     * @return this
     * @see SimpleWebsocket#setReadTimeout(int)
     */
    public T setReadTimeout(int timeoutMillis) {
        if (timeoutMillis < 0) throw new IllegalArgumentException("timeoutMillis must not be negative");
        this.readTimeout = timeoutMillis;
        return self();
    }

    /**
     * @return the write timeout in milliseconds
     * @see SimpleWebsocket#setWriteTimeout(int)
     */
    public int getWriteTimeout() {
        return writeTimeout;
    }

    /**
     * Set how long writing a single frame may take. Defaults to 15 seconds.
     *
     * @param timeoutMillis the write timeout in milliseconds, 0 to never time out
     * @return this
     * @see SimpleWebsocket#setWriteTimeout(int)
     */
    public T setWriteTimeout(int timeoutMillis) {
        if (timeoutMillis < 0) throw new IllegalArgumentException("timeoutMillis must not be negative");
        this.writeTimeout = timeoutMillis;
        return self();
    }

    /**
     * @return the send queue limit in bytes
     * @see SimpleWebsocket#setMaxQueuedBytes(long)
     */
    public long getMaxQueuedBytes() {
        return maxQueuedBytes;
    }

    /**
     * Set how many payload bytes may wait in the send queue in non-blocking mode. Defaults to 16 MiB.
     *
     * @param maxQueuedBytes the maximum number of queued payload bytes
     * @return this
     * @see SimpleWebsocket#setMaxQueuedBytes(long)
     */
    public T setMaxQueuedBytes(long maxQueuedBytes) {
        if (maxQueuedBytes < 0L) throw new IllegalArgumentException("maxQueuedBytes must not be negative");
        this.maxQueuedBytes = maxQueuedBytes;
        return self();
    }

    /**
     * @return true if incoming pings are answered automatically
     * @see SimpleWebsocket#setHandleIncomingPingsAutomatically(boolean)
     */
    public boolean isHandlingIncomingPingsAutomatically() {
        return handleIncomingPingsAutomatically;
    }

    /**
     * Set whether incoming pings are answered automatically. Defaults to true.
     *
     * @param handleIncomingPingsAutomatically true to answer pings automatically
     * @return this
     * @see SimpleWebsocket#setHandleIncomingPingsAutomatically(boolean)
     */
    public T setHandleIncomingPingsAutomatically(boolean handleIncomingPingsAutomatically) {
        this.handleIncomingPingsAutomatically = handleIncomingPingsAutomatically;
        return self();
    }

    /**
     * @return the ping interval in milliseconds
     * @see SimpleWebsocket#setPingInterval(long)
     */
    public long getPingInterval() {
        return pingInterval;
    }

    /**
     * Set how often to send pings to keep connections alive and detect peers that stopped responding. Defaults to 5
     * seconds. Note that {@link SimpleWebsocket#useNonBlockingMode(long)} sets its own interval.
     *
     * @param pingInterval milliseconds, 0 to not send pings
     * @return this
     * @see SimpleWebsocket#setPingInterval(long)
     */
    public T setPingInterval(long pingInterval) {
        if (pingInterval < 0L) throw new IllegalArgumentException("pingInterval must not be negative");
        this.pingInterval = pingInterval;
        return self();
    }

    /**
     * @return true if the peer may send compressed messages
     * @see #setAllowIncomingCompression(boolean)
     */
    public boolean isAllowingIncomingCompression() {
        return allowIncomingCompression;
    }

    /**
     * Set whether to negotiate the permessage-deflate extension (RFC 7692) so the peer may send compressed messages.
     * Defaults to true. Browsers compress what they send when it is negotiated.
     * <p>
     * Compression is negotiated for both directions at once: it is negotiated if this or
     * {@link #setCompressOutgoing(boolean)} is enabled, and once negotiated, the peer may compress what it sends
     * even if this is false.
     *
     * @param allowIncomingCompression true to let the peer compress messages
     * @return this
     */
    public T setAllowIncomingCompression(boolean allowIncomingCompression) {
        this.allowIncomingCompression = allowIncomingCompression;
        return self();
    }

    /**
     * @return true if outgoing messages are compressed when the peer supports it
     * @see #setCompressOutgoing(boolean)
     */
    public boolean isCompressingOutgoing() {
        return compressOutgoing;
    }

    /**
     * Set whether to compress outgoing text and binary messages when the peer supports permessage-deflate. Defaults
     * to false. Compression saves bandwidth for larger or repetitive messages, at the cost of CPU time and about
     * 300 KiB of memory per connection. Can also be changed per connection with
     * {@link SimpleWebsocket#setCompressOutgoing(boolean)}, if compression was negotiated.
     *
     * @param compressOutgoing true to compress outgoing messages
     * @return this
     */
    public T setCompressOutgoing(boolean compressOutgoing) {
        this.compressOutgoing = compressOutgoing;
        return self();
    }

    /**
     * @return the subprotocols, in order of preference, empty if none
     * @see #setSubprotocols(String...)
     */
    public List<String> getSubprotocols() {
        return subprotocols;
    }

    /**
     * Set the subprotocols (Sec-WebSocket-Protocol) to negotiate, in order of preference. On a
     * {@link WebSocketConnector} these are offered to the server, and the connection fails if the server picks one
     * that wasn't offered. On a {@link WebSocketAcceptor} these are the ones supported: the first one in this list
     * that the client offered is selected. If the client offered none of them, the connection is accepted without a
     * subprotocol. See {@link SimpleWebsocket#getSubprotocol()}.
     *
     * @param subprotocols the subprotocol names, case-sensitive
     * @return this
     * @throws IllegalArgumentException if a name is empty or contains characters not allowed in an HTTP token
     */
    public T setSubprotocols(String... subprotocols) {
        List<String> list = new ArrayList<>(Arrays.asList(subprotocols));
        for (String protocol : list) {
            if (!isToken(protocol)) {
                throw new IllegalArgumentException("Invalid subprotocol name: " + protocol);
            }
        }
        this.subprotocols = Collections.unmodifiableList(list);
        return self();
    }

    private static boolean isToken(String s) {
        if (s == null || s.isEmpty()) return false;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c <= 0x20 || c >= 0x7f || "()<>@,;:\\\"/[]?={}".indexOf(c) >= 0) return false;
        }
        return true;
    }

    boolean negotiateCompression() {
        return allowIncomingCompression || compressOutgoing;
    }

    /**
     * Apply these settings to a new connection.
     */
    void applyTo(SimpleWebsocket ws) throws IOException {
        ws.setMaxPayloadLength(maxPayloadLength);
        ws.setMaxMessageSize(maxMessageSize);
        ws.setReadTimeout(readTimeout);
        ws.setWriteTimeout(writeTimeout);
        ws.setMaxQueuedBytes(maxQueuedBytes);
        ws.setHandleIncomingPingsAutomatically(handleIncomingPingsAutomatically);
        ws.setCompressOutgoing(compressOutgoing);
        ws.setPingInterval(pingInterval);
    }
}
