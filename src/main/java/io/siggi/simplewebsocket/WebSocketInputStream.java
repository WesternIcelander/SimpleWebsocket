package io.siggi.simplewebsocket;

import java.io.IOException;
import java.io.InputStream;

/**
 * The content of one incoming message, read frame by frame as it arrives instead of being collected in memory first.
 * Returned by {@link SimpleWebsocket#readStream()}.
 * <p>
 * Text messages are validated as UTF-8 as they arrive. If the connection fails or closes before the end of the
 * message, reading throws an IOException.
 */
public final class WebSocketInputStream extends InputStream {
    private final SimpleWebsocket socket;
    private final int opcode;
    private byte[] chunk;
    private int position;
    private boolean lastChunk;
    private boolean closed;

    WebSocketInputStream(SimpleWebsocket socket, int opcode, byte[] firstChunk, boolean lastChunk) {
        this.socket = socket;
        this.opcode = opcode;
        this.chunk = firstChunk;
        this.lastChunk = lastChunk;
    }

    /**
     * @return {@link WebSocketMessage#OPCODE_TEXT} or {@link WebSocketMessage#OPCODE_BINARY}
     */
    public int getOpcode() {
        return opcode;
    }

    public boolean isText() {
        return opcode == WebSocketMessage.OPCODE_TEXT;
    }

    public boolean isBinary() {
        return opcode == WebSocketMessage.OPCODE_BINARY;
    }

    /**
     * @return true once the whole message has been read
     */
    boolean isFinished() {
        return lastChunk && position >= chunk.length;
    }

    /**
     * Make the next chunk available.
     *
     * @return false at the end of the message
     */
    private boolean fill() throws IOException {
        if (closed) throw new IOException("Stream closed");
        while (position >= chunk.length) {
            if (lastChunk) return false;
            SimpleWebsocket.StreamChunk next = socket.readStreamChunk();
            chunk = next.data;
            lastChunk = next.last;
            position = 0;
        }
        return true;
    }

    @Override
    public int read() throws IOException {
        if (!fill()) return -1;
        return chunk[position++] & 0xff;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        if (off < 0 || len < 0 || len > b.length - off) throw new IndexOutOfBoundsException();
        if (len == 0) return 0;
        if (!fill()) return -1;
        int n = Math.min(len, chunk.length - position);
        System.arraycopy(chunk, position, b, off, n);
        position += n;
        return n;
    }

    @Override
    public int available() {
        return closed ? 0 : chunk.length - position;
    }

    /**
     * Stop reading this message. The rest of it is skipped when the next message is read.
     */
    @Override
    public void close() {
        closed = true;
    }

    /**
     * Read and discard the rest of the message.
     */
    void skipRest() throws IOException {
        closed = false;
        position = chunk.length;
        while (fill()) {
            position = chunk.length;
        }
        closed = true;
    }
}
