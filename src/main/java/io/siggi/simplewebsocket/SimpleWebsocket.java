package io.siggi.simplewebsocket;

import io.siggi.http.HTTPRequest;

import javax.net.ssl.SSLSocket;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.DataFormatException;

public class SimpleWebsocket implements Closeable {
    private final Socket socket;
    private final InputStream in;
    private final OutputStream out;

    private final boolean isClient;
    private final SecureRandom random;

    /**
     * Close status code for a normal closure.
     */
    public static final int CLOSE_NORMAL = 1000;

    /**
     * Close status code for an endpoint going away, such as a server shutting down.
     */
    public static final int CLOSE_GOING_AWAY = 1001;

    /**
     * Close status code sent when an incoming frame or message exceeds the configured limits.
     */
    public static final int CLOSE_MESSAGE_TOO_BIG = 1009;

    /**
     * Close status code sent when the peer violates the WebSocket protocol.
     */
    public static final int CLOSE_PROTOCOL_ERROR = 1002;

    /**
     * Close status code sent when a text message is not valid UTF-8.
     */
    public static final int CLOSE_INVALID_DATA = 1007;

    /**
     * The largest frame or message size that can be received, limited by the maximum size of a Java array.
     */
    public static final long MAX_SIZE_LIMIT = Integer.MAX_VALUE - 8;

    private volatile long maxPayloadLength = 16384;
    private volatile long maxMessageSize = 1048576;
    private volatile long pingInterval = 5000L;
    private volatile int readTimeout = 15000;
    /**
     * When data was last received, or a keepalive ping sent, in blocking mode. Only used by the reading thread.
     */
    private long lastReadActivity = System.currentTimeMillis();
    /**
     * Payload of the pings sent automatically in blocking mode, so their pongs can be recognized and not returned.
     */
    private static final byte[] KEEPALIVE_PING_PAYLOAD = "SimpleWebsocket keepalive".getBytes(StandardCharsets.US_ASCII);
    private volatile boolean nonBlockingMode = false;
    private volatile boolean handleIncomingPingsAutomatically = true;

    /**
     * Held while writing a frame. Never acquire sendQueueLock while holding this.
     */
    private final ReentrantLock writeLock = new ReentrantLock();
    /**
     * A close frame has been written, nothing more may be written. Guarded by writeLock.
     */
    private boolean sentCloseFrame = false;

    /**
     * Held while sending a data message, and for as long as a message stream is open, so data messages don't get
     * mixed into the fragments of a stream. Control frames don't need it. A semaphore rather than a lock, so a
     * stream may be closed by a different thread than the one that opened it.
     */
    private final Semaphore messageLock = new Semaphore(1);
    /**
     * Payload size of each fragment sent by a message stream. Small enough for peers with a small frame limit, such
     * as another SimpleWebsocket with the default 16 KiB, even after compression adds its overhead.
     */
    private static final int STREAM_FRAGMENT_SIZE = 8192;

    /**
     * Guards the send queue and the close flags. Never held while doing I/O.
     */
    private final Object sendQueueLock = new Object();
    private volatile boolean closed = false;
    /**
     * A close frame has been queued, no more messages are accepted. Guarded by sendQueueLock.
     */
    private boolean closeQueued = false;
    private final List<WebSocketMessage> sendQueue = new LinkedList<>();
    /**
     * Total payload bytes in sendQueue. Guarded by sendQueueLock.
     */
    private long queuedBytes = 0L;
    private volatile long maxQueuedBytes = 16L * 1024L * 1024L;

    /**
     * How long close() waits to write the close frame before forcibly closing the socket.
     */
    private static final long CLOSE_TIMEOUT = 5000L;
    /**
     * How long to discard input after failing the connection, before closing the socket.
     */
    private static final long DISCARD_INPUT_TIMEOUT = 1000L;
    private volatile ScheduledFuture<?> forceCloseTimer;
    /**
     * The thread sending queued messages in non-blocking mode, null in blocking mode.
     */
    private volatile Thread outgoingThread;

    // What happened when closing, for getCloseInfo(). Guarded by closeInfoLock (taken without other locks held,
    // or while holding writeLock or sendQueueLock, but nothing is locked while holding it).
    private final Object closeInfoLock = new Object();
    private byte[] localClosePayload;
    private byte[] remoteClosePayload;
    private boolean closeFrameWritten;
    private boolean closeInitiatedByPeer;
    private IOException closeError;
    private volatile int writeTimeout = 15000;

    /**
     * The negotiated permessage-deflate extension, null if not negotiated. Set before the connection is used.
     */
    private PerMessageDeflate deflate;
    private volatile boolean compressOutgoing;
    private String subprotocol;
    private Map<String, List<String>> handshakeHeaders = Collections.emptyMap();

    private final long id;
    private static long nextId = 0;

    private static synchronized long id() {
        return nextId++;
    }

    SimpleWebsocket(Socket socket, boolean isClient) throws IOException {
        this.socket = socket;
        this.in = socket.getInputStream();
        this.out = socket.getOutputStream();
        this.socket.setSoTimeout(15000);
        this.id = id();
        this.isClient = isClient;
        this.random = isClient ? new SecureRandom() : null;
    }

    /**
     * Connect to a WebSocket server with default settings. Use a {@link WebSocketConnector} to change the settings.
     *
     * @param uri the URI, with scheme ws or wss
     * @return the WebSocket
     * @throws IOException if the connection or handshake fails
     */
    public static SimpleWebsocket connect(URI uri) throws IOException {
        return new WebSocketConnector().connect(uri);
    }

    /**
     * Connect to a WebSocket server with default settings, sending extra headers with the handshake request. Use a
     * {@link WebSocketConnector} to change the settings.
     *
     * @param uri     the URI, with scheme ws or wss
     * @param headers the headers to send, or null
     * @return the WebSocket
     * @throws IOException if the connection or handshake fails
     */
    public static SimpleWebsocket connect(URI uri, WebsocketHeaders headers) throws IOException {
        return new WebSocketConnector().connect(uri, headers);
    }

    /**
     * Accept a WebSocket upgrade request with default settings. Use a {@link WebSocketAcceptor} to change the
     * settings. If the client asks for a WebSocket version other than 13, a 426 Upgrade Required response listing
     * version 13 is sent, and an IOException is thrown.
     *
     * @param request the HTTP request
     * @return the WebSocket
     * @throws IOException if the request is not a WebSocket request, asks for an unsupported version, or the
     *                     connection could not be upgraded
     */
    public static SimpleWebsocket accept(HTTPRequest request) throws IOException {
        return new WebSocketAcceptor().accept(request);
    }

    public static boolean isWebsocketRequest(HTTPRequest request) {
        return SimpleWebsocketUtil.isWebsocketRequest(request);
    }

    /**
     * Get the maximum payload length of a single incoming frame.
     *
     * @return the maximum frame payload length in bytes
     */
    public long getMaxPayloadLength() {
        return maxPayloadLength;
    }

    /**
     * Set the maximum payload length of a single incoming frame. If a frame larger than this is received, the
     * connection is closed with status 1009 (Message Too Big). Defaults to 16 KiB. Values above
     * {@link #MAX_SIZE_LIMIT} are reduced to it.
     * <p>
     * Browsers send every message as a single frame, so this also limits the size of messages from a browser,
     * whatever {@link #setMaxMessageSize(long)} allows.
     *
     * @param maxPayloadLength the maximum frame payload length in bytes
     */
    public void setMaxPayloadLength(long maxPayloadLength) {
        if (maxPayloadLength < 0L) throw new IllegalArgumentException("maxPayloadLength must not be negative");
        this.maxPayloadLength = Math.min(maxPayloadLength, MAX_SIZE_LIMIT);
    }

    /**
     * Get the maximum total size of an incoming message, after reassembling all of its fragments.
     *
     * @return the maximum message size in bytes
     */
    public long getMaxMessageSize() {
        return maxMessageSize;
    }

    /**
     * Set the maximum total size of an incoming message, after reassembling all of its fragments. If a message grows
     * beyond this, the connection is closed with status 1009 (Message Too Big). Defaults to 1 MiB. Values above
     * {@link #MAX_SIZE_LIMIT} are reduced to it.
     * <p>
     * Each frame is also limited by {@link #setMaxPayloadLength(long)}, which defaults to 16 KiB. Browsers send every
     * message as a single frame, so to accept larger messages from a browser, raise the frame limit as well.
     *
     * @param maxMessageSize the maximum message size in bytes
     */
    public void setMaxMessageSize(long maxMessageSize) {
        if (maxMessageSize < 0L) throw new IllegalArgumentException("maxMessageSize must not be negative");
        this.maxMessageSize = Math.min(maxMessageSize, MAX_SIZE_LIMIT);
    }

    /**
     * Get the read timeout. See {@link #setReadTimeout(int)}.
     *
     * @return the read timeout in milliseconds, 0 if reads never time out
     * @throws IOException if the timeout could not be read from the socket
     */
    public int getReadTimeout() throws IOException {
        return readTimeout;
    }

    /**
     * Set how long a read may wait for data from the peer before failing with a
     * {@link java.net.SocketTimeoutException}. Defaults to 15 seconds.
     * <p>
     * The pings sent at the {@link #setPingInterval(long) ping interval} make a responsive peer send pongs, so with
     * pings enabled (the default) the timeout only triggers when the peer has stopped responding. In blocking mode,
     * pings are only sent while a thread is waiting in read, see {@link #setPingInterval(long)}.
     * <p>
     * Treat a timeout as fatal and close the connection.
     *
     * @param timeoutMillis the read timeout in milliseconds, 0 to never time out
     * @throws IOException if the timeout could not be set on the socket
     */
    public void setReadTimeout(int timeoutMillis) throws IOException {
        if (timeoutMillis < 0) throw new IllegalArgumentException("timeoutMillis must not be negative");
        socket.setSoTimeout(timeoutMillis);
        this.readTimeout = timeoutMillis;
    }

    /**
     * Get the write timeout. See {@link #setWriteTimeout(int)}.
     *
     * @return the write timeout in milliseconds, 0 if writes never time out
     */
    public int getWriteTimeout() {
        return writeTimeout;
    }

    /**
     * Set how long writing a single frame may take. If the peer stops reading, its receive buffer fills up and writes
     * block. When a write takes longer than this, the connection is closed and the write fails with an IOException,
     * so a peer that doesn't read can't block a sending thread forever. Defaults to 15 seconds.
     *
     * @param timeoutMillis the write timeout in milliseconds, 0 to never time out
     */
    public void setWriteTimeout(int timeoutMillis) {
        if (timeoutMillis < 0) throw new IllegalArgumentException("timeoutMillis must not be negative");
        this.writeTimeout = timeoutMillis;
    }

    /**
     * Get the send queue limit. See {@link #setMaxQueuedBytes(long)}.
     *
     * @return the maximum number of payload bytes waiting to be sent in non-blocking mode
     */
    public long getMaxQueuedBytes() {
        return maxQueuedBytes;
    }

    /**
     * Set how many payload bytes may wait in the send queue in non-blocking mode. If a {@link #send(WebSocketMessage)}
     * would go over this, the peer isn't keeping up: the connection is closed and send throws an IOException.
     * Defaults to 16 MiB.
     *
     * @param maxQueuedBytes the maximum number of queued payload bytes
     */
    public void setMaxQueuedBytes(long maxQueuedBytes) {
        if (maxQueuedBytes < 0L) throw new IllegalArgumentException("maxQueuedBytes must not be negative");
        this.maxQueuedBytes = maxQueuedBytes;
    }

    /**
     * Get why and how the connection closed.
     *
     * @return the close info, or null while the connection is open (see {@link #isOpen()})
     */
    public WebSocketCloseInfo getCloseInfo() {
        if (!closed) return null;
        synchronized (closeInfoLock) {
            return new WebSocketCloseInfo(remoteClosePayload, localClosePayload,
                    remoteClosePayload != null && closeFrameWritten, closeInitiatedByPeer, closeError);
        }
    }

    /**
     * Remember the first error that ends the connection.
     */
    private void recordError(IOException error) {
        synchronized (closeInfoLock) {
            if (closeError == null) closeError = error;
        }
    }

    private void recordLocalClose(byte[] payload) {
        synchronized (closeInfoLock) {
            if (localClosePayload == null) localClosePayload = payload;
        }
    }

    private void recordPeerClosedWithoutCloseFrame() {
        if (!receivedCloseFrame) {
            recordError(new EOFException("Connection closed by the peer without a close frame"));
        }
    }

    /**
     * Get the number of payload bytes waiting in the send queue, in non-blocking mode. Use it to notice a peer that
     * isn't keeping up, for example to skip sending it updates, before {@link #setMaxQueuedBytes(long) the limit}
     * closes the connection.
     *
     * @return the number of queued payload bytes, always 0 in blocking mode
     */
    public long getQueuedBytes() {
        synchronized (sendQueueLock) {
            return queuedBytes;
        }
    }

    /**
     * Get the number of messages (and fragments of message streams) waiting in the send queue, in non-blocking mode.
     *
     * @return the number of queued frames, always 0 in blocking mode
     */
    public int getQueuedMessageCount() {
        synchronized (sendQueueLock) {
            return sendQueue.size();
        }
    }

    /**
     * Get whether incoming pings are answered automatically. See {@link #setHandleIncomingPingsAutomatically(boolean)}.
     *
     * @return true if pings are answered automatically
     */
    public boolean isHandlingIncomingPingsAutomatically() {
        return handleIncomingPingsAutomatically;
    }

    /**
     * Set whether incoming pings are answered with a pong automatically. When enabled (the default), pings are not
     * returned by {@link #read()} or passed to listeners. When disabled, they are, and the application should reply
     * with {@link WebSocketMessage#createPong(WebSocketMessage)}.
     *
     * @param handleIncomingPingsAutomatically true to answer pings automatically
     */
    public void setHandleIncomingPingsAutomatically(boolean handleIncomingPingsAutomatically) {
        this.handleIncomingPingsAutomatically = handleIncomingPingsAutomatically;
    }

    /**
     * @return the address of the peer. For a server behind a reverse proxy, this is the proxy's address, the
     * client's address is usually in a handshake header such as X-Forwarded-For, see {@link #getHandshakeHeader}.
     */
    public InetSocketAddress getRemoteAddress() {
        return (InetSocketAddress) socket.getRemoteSocketAddress();
    }

    /**
     * @return the local address of the connection
     */
    public InetSocketAddress getLocalAddress() {
        return (InetSocketAddress) socket.getLocalSocketAddress();
    }

    /**
     * @return true if this is the client side of the connection, false if it is the server side
     */
    public boolean isClient() {
        return isClient;
    }

    /**
     * @return true if the connection uses TLS
     */
    public boolean isSecure() {
        return socket instanceof SSLSocket;
    }

    /**
     * @return true until the connection starts closing: after {@link #close()} is called, a close frame is received,
     * the connection fails, or the peer disconnects
     */
    public boolean isOpen() {
        return !closed;
    }

    void setHandshakeHeaders(Map<String, List<String>> handshakeHeaders) {
        this.handshakeHeaders = handshakeHeaders;
    }

    /**
     * Get the HTTP headers the peer sent during the handshake: the server's response headers on the client side
     * (cookies, custom headers, ...), the client's request headers on the server side.
     *
     * @return an unmodifiable map from header name (case-insensitive) to its values, in the order received
     */
    public Map<String, List<String>> getHandshakeHeaders() {
        return handshakeHeaders;
    }

    /**
     * Get the first value of a header the peer sent during the handshake. See {@link #getHandshakeHeaders()}.
     *
     * @param name the header name, case-insensitive
     * @return the first value, or null if the header wasn't sent
     */
    public String getHandshakeHeader(String name) {
        return SimpleWebsocketUtil.first(handshakeHeaders, name);
    }

    void setSubprotocol(String subprotocol) {
        this.subprotocol = subprotocol;
    }

    /**
     * Get the subprotocol (Sec-WebSocket-Protocol) negotiated during the handshake.
     *
     * @return the subprotocol, or null if none was negotiated
     * @see WebSocketSettings#setSubprotocols(String...)
     */
    public String getSubprotocol() {
        return subprotocol;
    }

    void setDeflate(PerMessageDeflate deflate, boolean compressOutgoing) {
        this.deflate = deflate;
        this.compressOutgoing = compressOutgoing;
    }

    /**
     * @return true if the permessage-deflate extension was negotiated, so either side may compress messages
     */
    public boolean isCompressionNegotiated() {
        return deflate != null;
    }

    /**
     * @return true if outgoing messages are compressed
     * @see #setCompressOutgoing(boolean)
     */
    public boolean isCompressingOutgoing() {
        return compressOutgoing && deflate != null;
    }

    /**
     * Set whether to compress outgoing text and binary messages. Only has an effect if compression was negotiated,
     * see {@link #isCompressionNegotiated()}. Can be changed at any time. The default comes from
     * {@link WebSocketSettings#setCompressOutgoing(boolean)}, which is off.
     *
     * @param compressOutgoing true to compress outgoing messages
     */
    public void setCompressOutgoing(boolean compressOutgoing) {
        this.compressOutgoing = compressOutgoing;
    }

    /**
     * Get the ping interval. See {@link #setPingInterval(long)}.
     *
     * @return milliseconds without incoming data before a ping is sent, 0 if pings are not sent
     */
    public long getPingInterval() {
        return pingInterval;
    }

    /**
     * Set how often to send pings to keep the connection alive and detect a peer that has stopped responding.
     * Defaults to 5 seconds.
     * <p>
     * In blocking mode, a ping is sent while a thread is waiting in {@link #read()} or {@link #readStream()} and
     * nothing has been received for this long. The peer's pong to such a ping is not returned by read. Pings keep a
     * responsive peer sending data, so {@link #setReadTimeout(int) the read timeout} only triggers when the peer has
     * stopped responding.
     * <p>
     * In non-blocking mode, a ping is sent at this interval by the outgoing thread.
     *
     * @param pingInterval milliseconds, 0 to not send pings
     */
    public void setPingInterval(long pingInterval) {
        if (pingInterval < 0L) throw new IllegalArgumentException("pingInterval must not be negative");
        this.pingInterval = pingInterval;
    }

    /**
     * Switch to non-blocking mode: incoming messages are passed to listeners, sends are queued, and a ping is sent
     * at the {@link #setPingInterval(long) ping interval}. Whether pings are answered automatically is kept as set by
     * {@link #setHandleIncomingPingsAutomatically(boolean)}.
     */
    public void useNonBlockingMode() {
        useNonBlockingMode(pingInterval, handleIncomingPingsAutomatically, null);
    }

    /**
     * Switch to non-blocking mode: incoming messages are passed to listeners, sends are queued, and a ping is sent
     * every pingFrequency milliseconds. Whether pings are answered automatically is kept as set by
     * {@link #setHandleIncomingPingsAutomatically(boolean)}.
     *
     * @param pingFrequency milliseconds between pings, 0 to not send pings; sets the
     *                      {@link #setPingInterval(long) ping interval}
     */
    public void useNonBlockingMode(long pingFrequency) {
        useNonBlockingMode(pingFrequency, handleIncomingPingsAutomatically, null);
    }

    public void useNonBlockingMode(long pingFrequency, boolean handleIncomingPingsAutomatically, ThreadFactory threadFactory) {
        synchronized (sendQueueLock) {
            if (nonBlockingMode) {
                return;
            }
            nonBlockingMode = true;
        }
        if (pingFrequency < 0L) pingFrequency = 0L;
        this.pingInterval = pingFrequency;
        this.handleIncomingPingsAutomatically = handleIncomingPingsAutomatically;
        Thread incoming;
        Thread outgoing;
        if (threadFactory == null) {
            incoming = new Thread(this::incomingThread);
            outgoing = new Thread(this::outgoingThread);
        } else {
            incoming = threadFactory.newThread(this::incomingThread);
            outgoing = threadFactory.newThread(this::outgoingThread);
        }
        incoming.setName("WebSocket-" + id + "-In");
        outgoing.setName("WebSocket-" + id + "-Out");
        // The incoming thread may need the outgoing thread to send a close frame as soon as it starts, and waits for
        // it to finish. A thread that hasn't been started yet counts as finished, so start the outgoing one first.
        this.outgoingThread = outgoing;
        outgoing.start();
        incoming.start();
    }

    /**
     * Read the next message, blocking until one arrives. Pong and close frames are returned too. Pings are answered
     * automatically and not returned, unless that has been turned off with
     * {@link #setHandleIncomingPingsAutomatically(boolean)}.
     * <p>
     * While waiting, a ping is sent when nothing has arrived for the {@link #setPingInterval(long) ping interval}
     * (5 seconds by default). Reads time out after the read timeout (15 seconds by default) if the peer doesn't
     * respond. See {@link #setReadTimeout(int)}.
     *
     * @return the message, or null if the connection was closed
     * @throws IOException if an I/O error occurs, or the read times out
     */
    public WebSocketMessage read() throws IOException {
        if (nonBlockingMode) {
            throw new IllegalStateException("Non blocking mode in use! Add an event listener instead!");
        }
        try {
            while (true) {
                WebSocketMessage msg = read0();
                if (msg != null && msg.getOpcode() == WebSocketMessage.OPCODE_PING
                        && handleIncomingPingsAutomatically) {
                    // Pongs are written directly rather than through send(), so they don't fail after close().
                    send0(WebSocketMessage.createPong(msg));
                    continue;
                }
                if (msg != null && isKeepalivePong(msg)) {
                    continue; // the answer to a ping sent by readFirstByte
                }
                return msg;
            }
        } catch (IOException e) {
            if (closed) {
                return null; // The socket was closed while closing the connection.
            }
            recordError(e);
            throw e;
        }
    }

    /**
     * Read the next message as a stream, for messages that are large or should be processed while they arrive.
     * Blocking mode only. The message's limits still apply, see {@link #setMaxMessageSize(long)}.
     * <p>
     * Read the stream to the end before reading the next message; if you don't, the rest of the message is skipped
     * by the next call to read or readStream. Control frames are handled automatically and never returned: pings
     * are always answered, pongs are ignored, and a close frame ends the connection (this returns null, or a stream
     * that was being read throws an IOException).
     *
     * @return the message's content, or null if the connection was closed
     * @throws IOException if an I/O error occurs, or the read times out
     */
    public WebSocketInputStream readStream() throws IOException {
        if (nonBlockingMode) {
            throw new IllegalStateException("Non blocking mode in use! Add an event listener instead!");
        }
        try {
            skipCurrentStream();
            while (true) {
                if (receivedCloseFrame) {
                    return null;
                }
                WebSocketPacket pkt = read1();
                if (pkt == null) {
                    recordPeerClosedWithoutCloseFrame();
                    abort();
                    return null;
                }
                if (pkt.opcode >= 0x8) {
                    if (pkt.opcode == WebSocketMessage.OPCODE_CLOSE) {
                        receivedClose(pkt.payload);
                        return null;
                    }
                    if (pkt.opcode == WebSocketMessage.OPCODE_PING) {
                        send0(WebSocketMessage.createPong(new WebSocketMessage(pkt.opcode, pkt.payload)));
                    }
                    continue;
                }
                byte[] content = dataFrameContent(pkt);
                if (content == null) {
                    return null;
                }
                currentStream = new WebSocketInputStream(this, readOpcode, content, pkt.fin);
                return currentStream;
            }
        } catch (IOException e) {
            if (closed) {
                return null;
            }
            recordError(e);
            throw e;
        }
    }

    static final class StreamChunk {
        final byte[] data;
        final boolean last;

        StreamChunk(byte[] data, boolean last) {
            this.data = data;
            this.last = last;
        }
    }

    /**
     * Read the next frame of the message being streamed, handling control frames in between.
     */
    StreamChunk readStreamChunk() throws IOException {
        while (true) {
            if (receivedCloseFrame) {
                throw new IOException("WebSocket closed before the end of the message");
            }
            WebSocketPacket pkt = read1();
            if (pkt == null) {
                recordPeerClosedWithoutCloseFrame();
                abort();
                throw new IOException("WebSocket closed before the end of the message");
            }
            if (pkt.opcode >= 0x8) {
                if (pkt.opcode == WebSocketMessage.OPCODE_CLOSE) {
                    receivedClose(pkt.payload);
                    throw new IOException("WebSocket closed before the end of the message");
                }
                if (pkt.opcode == WebSocketMessage.OPCODE_PING) {
                    send0(WebSocketMessage.createPong(new WebSocketMessage(pkt.opcode, pkt.payload)));
                }
                continue;
            }
            byte[] content = dataFrameContent(pkt);
            if (content == null) {
                throw new IOException("WebSocket connection failed: invalid message");
            }
            return new StreamChunk(content, pkt.fin);
        }
    }

    /**
     * The stream returned by the last readStream, if any.
     */
    private WebSocketInputStream currentStream;

    private void skipCurrentStream() throws IOException {
        WebSocketInputStream stream = currentStream;
        currentStream = null;
        if (stream != null && !stream.isFinished()) {
            stream.skipRest();
        }
    }

    /**
     * Reassembles fragmented messages.
     */
    private ByteArrayOutputStream readBuffer = new ByteArrayOutputStream();
    /**
     * Receives the output of decompressing a frame.
     */
    private ByteArrayOutputStream inflateBuffer = new ByteArrayOutputStream();
    /**
     * After a fragmented message larger than this, the reassembly buffer is replaced instead of reused, so a single
     * large message doesn't keep a large buffer allocated for the rest of the connection.
     */
    private static final int KEEP_READ_BUFFER_SIZE = 65536;
    // State of the message being received. Only used by the thread reading.
    private int readOpcode = 0;
    private boolean readCompressed = false;
    private boolean messageInProgress = false;
    private long readMessageSize = 0L;
    private final Utf8Validator utf8Validator = new Utf8Validator();
    private boolean receivedCloseFrame = false;

    private WebSocketMessage read0() throws IOException {
        skipCurrentStream();
        while (true) {
            if (receivedCloseFrame) {
                return null;
            }
            WebSocketPacket pkt = read1();
            if (pkt == null) {
                // The stream ended or the connection was failed, nothing more can be read.
                recordPeerClosedWithoutCloseFrame();
                abort();
                return null;
            }
            if (pkt.opcode == WebSocketMessage.OPCODE_CLOSE) {
                return receivedClose(pkt.payload);
            }
            if (pkt.opcode >= 0x8) {
                // Control frames may be interleaved with the fragments of a data message
                // and must not disturb the message being reassembled.
                return new WebSocketMessage(pkt.opcode, pkt.payload);
            }
            byte[] content = dataFrameContent(pkt);
            if (content == null) {
                return null;
            }
            if (pkt.fin && readBuffer.size() == 0) {
                return new WebSocketMessage(readOpcode, content); // the common case: a message in a single frame
            }
            readBuffer.write(content);
            if (pkt.fin) {
                byte[] payload = readBuffer.toByteArray();
                if (payload.length > KEEP_READ_BUFFER_SIZE) {
                    readBuffer = new ByteArrayOutputStream();
                } else {
                    readBuffer.reset();
                }
                return new WebSocketMessage(readOpcode, payload);
            }
        }
    }

    /**
     * Validate and answer a close frame from the peer.
     *
     * @return the close message, or null if it was invalid and the connection has been failed
     */
    private WebSocketMessage receivedClose(byte[] p) {
        if (p.length >= 2) {
            if (!isValidCloseCode(((p[0] & 0xff) << 8) | (p[1] & 0xff))) {
                return fail(CLOSE_PROTOCOL_ERROR, "Invalid close status code");
            }
            if (!isValidUtf8(p, 2)) {
                return fail(CLOSE_INVALID_DATA, "Close reason is not valid UTF-8");
            }
        } else if (p.length == 1) {
            return fail(CLOSE_PROTOCOL_ERROR, "Close frame with a 1 byte payload");
        }
        receivedCloseFrame = true;
        synchronized (closeInfoLock) {
            remoteClosePayload = p;
            closeInitiatedByPeer = localClosePayload == null;
        }
        // Answer with a close frame echoing the status code (unless we sent one already), then close.
        closeWith(p.length >= 2 ? new byte[]{p[0], p[1]} : new byte[0], false);
        return new WebSocketMessage(WebSocketMessage.OPCODE_CLOSE, p);
    }

    /**
     * Process a text, binary or continuation frame: check that it fits the message sequence, decompress it, and
     * validate text as UTF-8 as it arrives.
     *
     * @return the frame's content, or null if the connection has been failed
     */
    private byte[] dataFrameContent(WebSocketPacket pkt) throws IOException {
        if (pkt.opcode == WebSocketMessage.OPCODE_CONTINUATION) {
            if (!messageInProgress) {
                return fail(CLOSE_PROTOCOL_ERROR, "Continuation frame without a message to continue");
            }
        } else {
            if (messageInProgress) {
                return fail(CLOSE_PROTOCOL_ERROR, "New message before the previous one was finished");
            }
            readOpcode = pkt.opcode;
            readCompressed = pkt.compressed;
            readMessageSize = 0L;
            utf8Validator.reset();
        }
        byte[] content;
        if (readCompressed) {
            // Decompress as the frames arrive, the limit applies to the decompressed size.
            try {
                deflate.decompress(pkt.payload, pkt.fin, inflateBuffer, maxMessageSize - readMessageSize);
            } catch (DataFormatException e) {
                return fail(CLOSE_INVALID_DATA, "Invalid compressed data");
            } catch (PerMessageDeflate.TooBigException e) {
                return fail(CLOSE_MESSAGE_TOO_BIG, "Message too big");
            }
            content = inflateBuffer.toByteArray();
            if (content.length > KEEP_READ_BUFFER_SIZE) {
                inflateBuffer = new ByteArrayOutputStream();
            } else {
                inflateBuffer.reset();
            }
        } else {
            content = pkt.payload;
        }
        readMessageSize += content.length;
        if (readOpcode == WebSocketMessage.OPCODE_TEXT) {
            // Checked frame by frame, so invalid text fails the connection as soon as it arrives.
            if (!utf8Validator.feed(content, 0, content.length) || (pkt.fin && !utf8Validator.isComplete())) {
                return fail(CLOSE_INVALID_DATA, "Text is not valid UTF-8");
            }
        }
        messageInProgress = !pkt.fin;
        return content;
    }

    private WebSocketPacket read1() throws IOException {
        int b0 = readFirstByte();
        if (b0 == -1) {
            return null;
        }
        int b1 = in.read();
        if (b1 == -1) {
            return null;
        }
        boolean fin = (b0 & 0x80) != 0;
        boolean rsv1 = (b0 & 0x40) != 0;
        boolean rsv23 = (b0 & 0x30) != 0;
        int opcode = b0 & 0x0F;
        // RSV1 marks a compressed message, set only on its first frame, and only if permessage-deflate is in use.
        boolean compressed = rsv1 && deflate != null
                && (opcode == WebSocketMessage.OPCODE_TEXT || opcode == WebSocketMessage.OPCODE_BINARY);
        boolean mask = (b1 & 0x80) != 0;
        long lengthOfPayload = b1 & 0x7F;
        if (lengthOfPayload == 126L || lengthOfPayload == 127L) {
            byte[] extendedLength = readFully(lengthOfPayload == 126L ? 2 : 8);
            if (extendedLength == null) {
                return null;
            }
            lengthOfPayload = 0L;
            for (byte b : extendedLength) {
                lengthOfPayload = (lengthOfPayload << 8) | (b & 0xffL);
            }
        }
        boolean controlFrame = opcode >= 0x8;
        if (rsv23 || (rsv1 && !compressed)) { // reserved bits must be 0 unless an extension defines them
            return fail(CLOSE_PROTOCOL_ERROR, "Reserved bits set");
        }
        if (!isKnownOpcode(opcode)) {
            return fail(CLOSE_PROTOCOL_ERROR, "Unknown opcode " + opcode);
        }
        if (controlFrame && (!fin || lengthOfPayload > 125L)) { // control frames can't be fragmented or long
            return fail(CLOSE_PROTOCOL_ERROR, "Fragmented or too long control frame");
        }
        if (mask == isClient) { // clients must mask their frames, servers must not
            return fail(CLOSE_PROTOCOL_ERROR, isClient ? "Masked frame from server" : "Unmasked frame from client");
        }
        // Check the limits before allocating anything. A 64-bit length with the high bit set is negative.
        // Compressed messages are checked against maxMessageSize while decompressing instead.
        boolean partOfCompressedMessage = compressed
                || (opcode == WebSocketMessage.OPCODE_CONTINUATION && messageInProgress && readCompressed);
        long messageSizeSoFar = opcode == WebSocketMessage.OPCODE_CONTINUATION ? readMessageSize : 0L;
        if (lengthOfPayload < 0L
                || lengthOfPayload > maxPayloadLength
                || (!controlFrame && !partOfCompressedMessage && messageSizeSoFar + lengthOfPayload > maxMessageSize)) {
            return fail(CLOSE_MESSAGE_TOO_BIG, lengthOfPayload > maxPayloadLength || lengthOfPayload < 0L
                    ? "Frame too big" : "Message too big");
        }
        byte[] maskKey = null;
        if (mask) {
            maskKey = readFully(4);
            if (maskKey == null) {
                return null;
            }
        }
        byte[] payload = readFully((int) lengthOfPayload);
        if (payload == null) {
            return null;
        }
        if (mask) {
            for (int i = 0; i < payload.length; i++) {
                payload[i] ^= maskKey[i & 3];
            }
        }
        return new WebSocketPacket(fin, opcode, payload, compressed);
    }

    /**
     * Read the first byte of a frame. In blocking mode with pings enabled, wait in steps so a ping can be sent when
     * nothing has arrived for the ping interval. Only here, between frames, can a read time out without losing part
     * of a frame.
     */
    private int readFirstByte() throws IOException {
        long interval = pingInterval;
        if (nonBlockingMode || interval <= 0L || closed) {
            int b = in.read();
            lastReadActivity = System.currentTimeMillis();
            return b;
        }
        int timeout = readTimeout;
        long deadline = timeout > 0 ? System.currentTimeMillis() + timeout : Long.MAX_VALUE;
        try {
            while (true) {
                long now = System.currentTimeMillis();
                long untilPing = lastReadActivity + interval - now;
                if (untilPing <= 0L) {
                    send0(new WebSocketMessage(WebSocketMessage.OPCODE_PING, KEEPALIVE_PING_PAYLOAD));
                    lastReadActivity = now;
                    untilPing = interval;
                }
                long untilDeadline = deadline - now;
                if (untilDeadline <= 0L) {
                    throw new SocketTimeoutException("Read timed out");
                }
                socket.setSoTimeout((int) Math.max(1L, Math.min(Math.min(untilPing, untilDeadline), Integer.MAX_VALUE)));
                try {
                    int b = in.read();
                    lastReadActivity = System.currentTimeMillis();
                    return b;
                } catch (SocketTimeoutException e) {
                    // Nothing arrived yet: check whether a ping is due, or the read timeout has passed.
                }
            }
        } finally {
            socket.setSoTimeout(timeout); // the rest of the frame is read with the normal timeout
        }
    }

    private static boolean isKeepalivePong(WebSocketMessage msg) {
        return msg.getOpcode() == WebSocketMessage.OPCODE_PONG
                && java.util.Arrays.equals(msg.rawBytes(), KEEPALIVE_PING_PAYLOAD);
    }

    static boolean isValidUtf8(byte[] bytes, int offset) {
        try {
            StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes, offset, bytes.length - offset));
            return true;
        } catch (CharacterCodingException e) {
            return false;
        }
    }

    private static boolean isValidCloseCode(int code) {
        // 1004, 1005, 1006 and 1015 are reserved and must never be sent, 1016-2999 are unassigned.
        return (code >= 1000 && code <= 1003) || (code >= 1007 && code <= 1014) || (code >= 3000 && code <= 4999);
    }

    private static boolean isKnownOpcode(int opcode) {
        switch (opcode) {
            case WebSocketMessage.OPCODE_CONTINUATION:
            case WebSocketMessage.OPCODE_TEXT:
            case WebSocketMessage.OPCODE_BINARY:
            case WebSocketMessage.OPCODE_CLOSE:
            case WebSocketMessage.OPCODE_PING:
            case WebSocketMessage.OPCODE_PONG:
                return true;
            default:
                return false;
        }
    }

    /**
     * Read exactly length bytes.
     *
     * @return the bytes, or null if the stream ended first
     */
    private byte[] readFully(int length) throws IOException {
        byte[] bytes = new byte[length];
        int amountRead = 0;
        while (amountRead < length) {
            int c = in.read(bytes, amountRead, length - amountRead);
            if (c == -1) {
                return null;
            }
            amountRead += c;
        }
        return bytes;
    }

    /**
     * Fail the connection: send a close frame with the status code and close.
     *
     * @return null, for convenient use as {@code return fail(code);} in the read methods
     */
    private <T> T fail(int statusCode, String reason) {
        recordError(new IOException("The peer violated the protocol, closed with status " + statusCode + ": " + reason));
        closeWithStatus(statusCode, reason);
        return null;
    }

    /**
     * Send a binary message as a stream, for content that is large or produced bit by bit. The data is sent in
     * fragments as it is written, and the message ends when the stream is closed. Use try-with-resources:
     * <pre>{@code
     * try (OutputStream out = ws.sendBinaryStream()) {
     *     Files.copy(path, out);
     * }
     * }</pre>
     * While the stream is open, other text and binary messages wait in {@link #send(WebSocketMessage)} until it is
     * closed (pings, pongs and close frames don't wait). So always close it, even when an error occurs.
     *
     * @return the stream
     * @throws IOException if the connection is closed
     */
    public OutputStream sendBinaryStream() throws IOException {
        return openStream(WebSocketMessage.OPCODE_BINARY);
    }

    /**
     * Send a text message as a stream, for content that is large or produced bit by bit. See
     * {@link #sendBinaryStream()}, the same rules apply.
     *
     * @return the writer, which encodes as UTF-8
     * @throws IOException if the connection is closed
     */
    public Writer sendTextStream() throws IOException {
        return new OutputStreamWriter(openStream(WebSocketMessage.OPCODE_TEXT), StandardCharsets.UTF_8);
    }

    private OutputStream openStream(int opcode) throws IOException {
        if (closed) {
            throw new IOException("WebSocket is closed");
        }
        acquireMessageLock();
        PerMessageDeflate deflate = this.deflate;
        boolean compress = compressOutgoing && deflate != null && deflate.canCompressStream();
        return new MessageOutputStream(opcode, compress);
    }

    /**
     * One frame of a message sent as a stream.
     */
    static final class Fragment extends WebSocketMessage {
        final boolean fin;
        final boolean first;
        final boolean compressed;

        Fragment(int opcode, byte[] bytes, boolean first, boolean fin, boolean compressed) {
            super(first ? opcode : WebSocketMessage.OPCODE_CONTINUATION, bytes);
            this.first = first;
            this.fin = fin;
            this.compressed = compressed;
        }
    }

    private final class MessageOutputStream extends OutputStream {
        private final int opcode;
        private final boolean compressed;
        private final byte[] buffer = new byte[STREAM_FRAGMENT_SIZE];
        private int count;
        private boolean first = true;
        private boolean finished;

        MessageOutputStream(int opcode, boolean compressed) {
            this.opcode = opcode;
            this.compressed = compressed;
        }

        @Override
        public void write(int b) throws IOException {
            if (finished) throw new IOException("Stream closed");
            if (count == buffer.length) sendFragment(false);
            buffer[count++] = (byte) b;
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            if (off < 0 || len < 0 || len > b.length - off) throw new IndexOutOfBoundsException();
            if (finished) throw new IOException("Stream closed");
            while (len > 0) {
                if (count == buffer.length) sendFragment(false);
                int n = Math.min(len, buffer.length - count);
                System.arraycopy(b, off, buffer, count, n);
                count += n;
                off += n;
                len -= n;
            }
        }

        /**
         * Send what has been written so far as a fragment.
         */
        @Override
        public void flush() throws IOException {
            if (finished) throw new IOException("Stream closed");
            if (count > 0) sendFragment(false);
        }

        /**
         * Send the rest and end the message. Lets other messages be sent again, even if this throws.
         */
        @Override
        public void close() throws IOException {
            if (finished) return;
            try {
                sendFragment(true);
            } finally {
                finished = true;
                messageLock.release();
            }
        }

        private void sendFragment(boolean fin) throws IOException {
            byte[] data = new byte[count];
            System.arraycopy(buffer, 0, data, 0, count);
            count = 0;
            Fragment fragment = new Fragment(opcode, data, first, fin, compressed);
            first = false;
            try {
                send2(fragment);
            } catch (IOException e) {
                if (!finished) {
                    finished = true;
                    messageLock.release();
                }
                throw e;
            }
        }
    }

    /**
     * Send a message. In non-blocking mode the message is queued and sent by the outgoing thread.
     * <p>
     * Text and binary messages wait while a message stream from {@link #sendBinaryStream()} or
     * {@link #sendTextStream()} is open, until it is closed.
     *
     * @param msg the message to send
     * @throws IOException if the connection is closed or closing, or the message could not be written
     */
    public void send(WebSocketMessage msg) throws IOException {
        if (msg.isControlMessage()) {
            send2(msg);
            return;
        }
        // Wait while a message stream is open, its fragments must not be interleaved with other messages.
        acquireMessageLock();
        try {
            send2(msg);
        } finally {
            messageLock.release();
        }
    }

    private void acquireMessageLock() throws IOException {
        try {
            messageLock.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Interrupted while waiting for a message stream to be closed");
        }
    }

    /**
     * Send a frame: queue it in non-blocking mode, write it in blocking mode.
     */
    private void send2(WebSocketMessage msg) throws IOException {
        boolean isClose = msg.getOpcode() == WebSocketMessage.OPCODE_CLOSE;
        if (nonBlockingMode) {
            synchronized (sendQueueLock) {
                if (closeQueued) {
                    if (isClose) return;
                    throw new IOException("WebSocket is closed");
                }
                if (isClose || queuedBytes + msg.getLength() <= maxQueuedBytes) {
                    if (isClose) {
                        closeQueued = true;
                        recordLocalClose(msg.rawBytes());
                    }
                    sendQueue.add(msg);
                    queuedBytes += msg.getLength();
                    sendQueueLock.notifyAll();
                    return;
                }
            }
            // The peer isn't keeping up. Drop the connection rather than buffer without limit.
            recordError(new IOException("Send queue full, the peer isn't reading fast enough"));
            abort();
            throw new IOException("Send queue full, closed the WebSocket");
        }
        writeLock.lock();
        try {
            if (sentCloseFrame) {
                if (isClose) return;
                throw new IOException("WebSocket is closed");
            }
            writeFrame(msg);
        } finally {
            writeLock.unlock();
        }
    }

    private void send0(WebSocketMessage msg) throws IOException {
        writeLock.lock();
        try {
            writeFrame(msg);
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * Write a frame, unless a close frame has already been written. Must hold writeLock.
     */
    private void writeFrame(WebSocketMessage msg) throws IOException {
        if (sentCloseFrame) return;
        if (msg.getOpcode() == WebSocketMessage.OPCODE_CLOSE) {
            sentCloseFrame = true;
            synchronized (closeInfoLock) {
                closeFrameWritten = true;
                if (localClosePayload == null) localClosePayload = msg.rawBytes();
            }
        }
        int timeout = writeTimeout;
        ScheduledFuture<?> timer = timeout > 0
                ? closeTimer().schedule(this::writeTimedOut, timeout, TimeUnit.MILLISECONDS)
                : null;
        try {
            send1(msg);
        } finally {
            if (timer != null) timer.cancel(false);
        }
        if (sentCloseFrame) {
            // Nothing may be sent after a close frame. Half-close so the peer sees the end of the stream, while we
            // can still read its close frame.
            try {
                socket.shutdownOutput();
            } catch (IOException | UnsupportedOperationException ignored) {
                // SSLSocket doesn't support half-closing.
            }
        }
    }

    /**
     * A write took longer than the write timeout, the peer has stopped reading. Closing the socket makes the stuck
     * write fail with an IOException.
     */
    private void writeTimedOut() {
        recordError(new SocketTimeoutException("Write timed out, the peer isn't reading"));
        abort();
    }

    /**
     * Close the connection immediately without a close frame, discarding anything queued.
     */
    private void abort() {
        markClosed();
        closeSocket();
    }

    private void send1(WebSocketMessage msg) throws IOException {
        // Build the whole frame and write it at once: two writes per frame interact badly with Nagle's algorithm
        // and delayed ACKs.
        byte[] compressedPayload = null;
        boolean fin = true;
        boolean rsv1 = false;
        PerMessageDeflate deflate = this.deflate;
        if (msg instanceof Fragment) {
            Fragment fragment = (Fragment) msg;
            fin = fragment.fin;
            if (fragment.compressed) {
                // The fragments of a stream are compressed as one message, with one deflate context.
                compressedPayload = deflate.compress(msg.rawBytes(), 0, msg.getLength(), fin);
                rsv1 = fragment.first;
            }
        } else if (compressOutgoing && deflate != null && !msg.isControlMessage()
                && deflate.canCompress(msg.getLength())) {
            compressedPayload = deflate.compress(msg.rawBytes(), 0, msg.getLength(), true);
            rsv1 = true;
        }
        int len = compressedPayload != null ? compressedPayload.length : msg.getLength();
        int headerLength = len < 126 ? 2 : (len <= 65535 ? 4 : 10);
        int payloadOffset = isClient ? headerLength + 4 : headerLength;
        byte[] frame = new byte[payloadOffset + len];
        frame[0] = (byte) ((fin ? 0x80 : 0) | (rsv1 ? 0x40 : 0) | (msg.getOpcode() & 0xF));
        if (len < 126) {
            frame[1] = (byte) len;
        } else if (len <= 65535) {
            frame[1] = (byte) 126;
            frame[2] = (byte) (len >> 8);
            frame[3] = (byte) len;
        } else {
            frame[1] = (byte) 127;
            for (int i = 0; i < 8; i++) {
                frame[2 + i] = (byte) ((long) len >>> (56 - 8 * i));
            }
        }
        if (compressedPayload != null) {
            System.arraycopy(compressedPayload, 0, frame, payloadOffset, len);
        } else {
            msg.copyTo(frame, payloadOffset);
        }
        if (isClient) {
            // Clients must mask every frame with a fresh random key.
            frame[1] |= (byte) 0x80;
            byte[] maskKey = new byte[4];
            random.nextBytes(maskKey);
            System.arraycopy(maskKey, 0, frame, headerLength, 4);
            for (int i = 0; i < len; i++) {
                frame[payloadOffset + i] ^= maskKey[i & 3];
            }
        }
        out.write(frame);
        out.flush();
    }

    /**
     * XOR the message with the mask key, in place.
     *
     * @param maskKey the 4-byte mask key, or null to leave the message unchanged
     * @param message the message, which is modified
     * @return the same array as message
     * @deprecated Internal helper that was public by mistake, no longer used by this library. It modifies the array
     * passed to it. Will be removed in a future version.
     */
    @Deprecated
    public byte[] maskMessage(byte[] maskKey, byte[] message) {
        if (maskKey != null) {
            for (int i = 0; i < message.length; i++) {
                message[i] = (byte) ((((int) message[i]) & 0xff) ^ (((int) maskKey[i % 4]) & 0xff));
            }
        }
        return message;
    }

    /**
     * Fail the connection: send a close frame with the status code and close.
     */
    private void closeWithStatus(int statusCode, String reason) {
        closeWith(closePayload(statusCode, reason), true);
    }

    private static byte[] closePayload(int statusCode, String reason) {
        byte[] reasonBytes = reason == null ? new byte[0] : reason.getBytes(StandardCharsets.UTF_8);
        byte[] payload = new byte[2 + reasonBytes.length];
        payload[0] = (byte) (statusCode >> 8);
        payload[1] = (byte) statusCode;
        System.arraycopy(reasonBytes, 0, payload, 2, reasonBytes.length);
        return payload;
    }

    /**
     * Send a close frame with the given payload and close the socket. Only called from the thread reading from the
     * socket.
     *
     * @param payload      the close frame payload
     * @param discardInput true when failing the connection: unread input is discarded for a short while before
     *                     closing, because closing a socket with unread input sends a TCP reset, which can make the
     *                     peer lose the close frame
     */
    private void closeWith(byte[] payload, boolean discardInput) {
        recordLocalClose(payload);
        scheduleForceClose();
        Thread outgoing = outgoingThread;
        if (outgoing != null) {
            // Non-blocking mode: messages the application already queued are sent before the close frame, rather
            // than dropped. The outgoing thread exits once the close frame has been written.
            synchronized (sendQueueLock) {
                if (!closeQueued) {
                    sendQueue.add(new WebSocketMessage(WebSocketMessage.OPCODE_CLOSE, payload));
                    closeQueued = true;
                }
                closed = true;
                sendQueueLock.notifyAll();
            }
            joinWithin(outgoing, CLOSE_TIMEOUT);
        } else {
            writeCloseFrame(payload);
        }
        markClosed();
        if (discardInput) {
            discardInput();
        }
        closeSocket();
    }

    /**
     * Close the connection, sending a close frame first. The socket is closed when the peer answers with its own
     * close frame (read by whichever thread is reading), or after 5 seconds.
     * <p>
     * In non-blocking mode this returns immediately: messages already queued are sent first, then the close frame.
     *
     * @throws IOException never in practice, errors while closing are ignored
     */
    @Override
    public void close() throws IOException {
        close0(new byte[0]);
    }

    /**
     * Close the connection with a status code. See {@link #close(int, String)}.
     *
     * @param statusCode the close status code, such as {@link #CLOSE_NORMAL}
     * @throws IOException never in practice, errors while closing are ignored
     */
    public void close(int statusCode) throws IOException {
        close(statusCode, null);
    }

    /**
     * Close the connection with a status code and a reason, which the peer receives in the close frame. Otherwise
     * the same as {@link #close()}. Does nothing if the connection is already closed or closing.
     *
     * @param statusCode the close status code: 1000-1003, 1007-1014 (see the CLOSE_ constants), or 3000-4999 for
     *                   application defined codes
     * @param reason     a short human readable reason, at most 123 bytes as UTF-8, or null
     * @throws IllegalArgumentException if the status code may not be sent, or the reason is too long
     * @throws IOException              never in practice, errors while closing are ignored
     */
    public void close(int statusCode, String reason) throws IOException {
        if (!isValidCloseCode(statusCode)) {
            throw new IllegalArgumentException("Invalid close status code: " + statusCode);
        }
        byte[] reasonBytes = reason == null ? new byte[0] : reason.getBytes(StandardCharsets.UTF_8);
        if (reasonBytes.length > 123) { // control frame payloads are limited to 125 bytes, 2 are the status code
            throw new IllegalArgumentException("Close reason is longer than 123 bytes as UTF-8");
        }
        byte[] payload = new byte[2 + reasonBytes.length];
        payload[0] = (byte) (statusCode >> 8);
        payload[1] = (byte) statusCode;
        System.arraycopy(reasonBytes, 0, payload, 2, reasonBytes.length);
        close0(payload);
    }

    private void close0(byte[] payload) {
        boolean letOutgoingThreadFinish;
        synchronized (sendQueueLock) {
            if (closed) {
                return;
            }
            recordLocalClose(payload);
            closed = true;
            letOutgoingThreadFinish = nonBlockingMode;
            if (letOutgoingThreadFinish && !closeQueued) {
                sendQueue.add(new WebSocketMessage(WebSocketMessage.OPCODE_CLOSE, payload));
            }
            closeQueued = true;
            sendQueueLock.notifyAll();
        }
        scheduleForceClose();
        if (letOutgoingThreadFinish) {
            return; // The outgoing thread sends what's queued, then the close frame.
        }
        if (!writeCloseFrame(payload)) {
            closeSocket();
        }
    }

    /**
     * Write a close frame, unless one has been written already. Waits at most {@link #CLOSE_TIMEOUT} for another
     * thread's write to finish.
     *
     * @return true if a close frame has been written, by this call or earlier
     */
    private boolean writeCloseFrame(byte[] payload) {
        if (!lockWithin(writeLock, CLOSE_TIMEOUT)) {
            return false;
        }
        try {
            writeFrame(new WebSocketMessage(WebSocketMessage.OPCODE_CLOSE, payload));
            return true;
        } catch (IOException e) {
            return false;
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * Acquire the lock, waiting at most timeoutMillis. Unlike {@link ReentrantLock#tryLock(long, TimeUnit)}, this
     * keeps waiting if the thread is interrupted (and restores the interrupt status afterwards), so closing from an
     * interrupted thread, e.g. during an executor shutdown, still sends the close frame.
     */
    private static boolean lockWithin(ReentrantLock lock, long timeoutMillis) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        boolean interrupted = false;
        try {
            while (true) {
                try {
                    return lock.tryLock(Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Wait for the thread to finish, at most timeoutMillis. Keeps waiting if interrupted, restoring the interrupt
     * status afterwards.
     */
    private static void joinWithin(Thread thread, long timeoutMillis) {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        boolean interrupted = false;
        long remaining;
        while (thread.isAlive() && (remaining = deadline - System.currentTimeMillis()) > 0L) {
            try {
                thread.join(remaining);
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void markClosed() {
        synchronized (sendQueueLock) {
            closed = true;
            closeQueued = true;
            sendQueue.clear();
            queuedBytes = 0L;
            sendQueueLock.notifyAll();
        }
    }

    /**
     * Read and discard input until the peer closes the connection, for at most {@link #DISCARD_INPUT_TIMEOUT}.
     */
    private void discardInput() {
        long deadline = System.currentTimeMillis() + DISCARD_INPUT_TIMEOUT;
        byte[] buffer = new byte[8192];
        try {
            long remaining;
            while ((remaining = deadline - System.currentTimeMillis()) > 0L) {
                socket.setSoTimeout((int) remaining);
                if (in.read(buffer) == -1) {
                    return;
                }
            }
        } catch (IOException ignored) {
        }
    }

    /**
     * Make sure the socket gets closed after {@link #CLOSE_TIMEOUT} even if the peer never completes the closing
     * handshake. This also unblocks any thread stuck writing to a peer that isn't reading.
     */
    private void scheduleForceClose() {
        synchronized (sendQueueLock) {
            if (forceCloseTimer == null) {
                forceCloseTimer = closeTimer().schedule(this::closeSocket, CLOSE_TIMEOUT, TimeUnit.MILLISECONDS);
            }
        }
    }

    private void closeSocket() {
        ScheduledFuture<?> timer = forceCloseTimer;
        if (timer != null) {
            timer.cancel(false);
        }
        try {
            socket.close();
        } catch (IOException ignored) {
        }
        PerMessageDeflate deflate = this.deflate;
        if (deflate != null) {
            deflate.end(); // free native memory now rather than whenever the garbage collector gets to it
        }
    }

    static ScheduledExecutorService closeTimer() {
        return CloseTimer.INSTANCE;
    }

    private static class CloseTimer {
        // Created on first use (class initialization is lazy), shared by all websockets.
        private static final ScheduledThreadPoolExecutor INSTANCE = new ScheduledThreadPoolExecutor(1, r -> {
            Thread t = new Thread(r, "SimpleWebsocket-CloseTimer");
            t.setDaemon(true);
            return t;
        });

        static {
            INSTANCE.setRemoveOnCancelPolicy(true);
        }
    }

    // Copy-on-write, so listeners can add or remove listeners from inside a callback.
    private final Set<WebSocketListener> listeners = new CopyOnWriteArraySet<>();

    public void addListener(WebSocketListener listener) {
        listeners.add(listener);
    }

    public void removeListener(WebSocketListener listener) {
        listeners.remove(listener);
    }

    private void incomingThread() {
        try {
            while (true) {
                WebSocketMessage msg = read0();
                if (msg == null) {
                    break;
                }
                switch (msg.getOpcode()) {
                    case WebSocketMessage.OPCODE_PING:
                        if (handleIncomingPingsAutomatically) {
                            send(WebSocketMessage.createPong(msg));
                            continue;
                        } else {
                            break;
                        }
                    case WebSocketMessage.OPCODE_PONG:
                        break;
                }
                for (WebSocketListener listener : listeners) {
                    try {
                        listener.receivedMessage(this, msg);
                    } catch (Exception e) {
                    }
                }
            }
        } catch (Exception e) {
            if (e instanceof IOException && !closed) recordError((IOException) e);
        } finally {
            try {
                close();
            } catch (Exception e) {
            }
            WebSocketCloseInfo closeInfo = getCloseInfo();
            for (WebSocketListener listener : listeners) {
                try {
                    listener.socketClosed(this, closeInfo);
                } catch (Exception e) {
                }
            }
        }
    }

    private void outgoingThread() {
        long lastSentPing = System.currentTimeMillis();
        try {
            while (true) {
                WebSocketMessage msg = null;
                // Pick the next thing to send while holding the queue lock, but write it after releasing the lock,
                // so a peer that stops reading can't block close() or send().
                synchronized (sendQueueLock) {
                    while (true) {
                        if (!sendQueue.isEmpty()) {
                            msg = sendQueue.remove(0);
                            queuedBytes -= msg.getLength();
                            break;
                        }
                        if (closed) {
                            // Everything queued before close() has been sent, including the close frame. The
                            // socket is closed when the peer answers, or by the force-close timer.
                            return;
                        }
                        long pingFrequency = pingInterval;
                        if (pingFrequency <= 0L) {
                            // Pings disabled, wait until there's something to send.
                            sendQueueLock.wait();
                            continue;
                        }
                        long untilPing = lastSentPing + pingFrequency - System.currentTimeMillis();
                        if (untilPing <= 0L) {
                            break;
                        }
                        sendQueueLock.wait(untilPing);
                    }
                }
                if (msg == null) {
                    lastSentPing = System.currentTimeMillis();
                    msg = WebSocketMessage.create(WebSocketMessage.OPCODE_PING);
                }
                send0(msg);
            }
        } catch (IOException | InterruptedException e) {
            if (e instanceof IOException && !closed) recordError((IOException) e);
            abort();
        }
    }

    private static class WebSocketPacket {
        private final boolean fin;
        private final int opcode;
        private final byte[] payload;
        private final boolean compressed;

        private WebSocketPacket(boolean fin, int opcode, byte[] payload, boolean compressed) {
            this.fin = fin;
            this.opcode = opcode;
            this.payload = payload;
            this.compressed = compressed;
        }
    }
}
