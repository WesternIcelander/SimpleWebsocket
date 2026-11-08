package io.siggi.simplewebsocket;

import java.io.IOException;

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
     * Set the maximum payload length of a single incoming frame. Defaults to 16 KiB.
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
     * Set the maximum size of an incoming message, after reassembling its fragments. Defaults to 1 MiB.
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
     * Apply these settings to a new connection.
     */
    void applyTo(SimpleWebsocket ws) throws IOException {
        ws.setMaxPayloadLength(maxPayloadLength);
        ws.setMaxMessageSize(maxMessageSize);
        ws.setReadTimeout(readTimeout);
        ws.setWriteTimeout(writeTimeout);
        ws.setMaxQueuedBytes(maxQueuedBytes);
        ws.setHandleIncomingPingsAutomatically(handleIncomingPingsAutomatically);
    }
}
