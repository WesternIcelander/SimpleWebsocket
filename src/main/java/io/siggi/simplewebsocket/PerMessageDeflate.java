package io.siggi.simplewebsocket;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.DataFormatException;
import java.util.zip.Deflater;
import java.util.zip.Inflater;

/**
 * The permessage-deflate extension (RFC 7692): negotiation, and the compression state of one connection.
 * <p>
 * Java's Deflater always uses a 15 bit window. When the peer limits our window to fewer bits, only messages no
 * larger than the window are compressed, each with a fresh compression context, so no back-reference can reach
 * further than the peer allows. Our Inflater uses a 15 bit window, which can decompress any window size.
 */
final class PerMessageDeflate {
    static final String NAME = "permessage-deflate";
    /**
     * Offered by the client: we can handle the server limiting our window.
     */
    static final String CLIENT_OFFER = NAME + "; client_max_window_bits";

    private static final byte[] TAIL = {0x00, 0x00, (byte) 0xff, (byte) 0xff};

    /**
     * The response header the server sends, null on the client side.
     */
    final String responseHeader;
    /**
     * Our compression context must be reset after each message.
     */
    private final boolean localNoContextTakeover;
    /**
     * The window size the peer allows for our compressed messages.
     */
    private final int localMaxWindowBits;

    private final Object deflateLock = new Object();
    private final Object inflateLock = new Object();
    private Deflater deflater;
    private Inflater inflater;
    private boolean ended;

    private PerMessageDeflate(String responseHeader, boolean localNoContextTakeover, int localMaxWindowBits) {
        this.responseHeader = responseHeader;
        this.localNoContextTakeover = localNoContextTakeover || localMaxWindowBits < 15;
        this.localMaxWindowBits = localMaxWindowBits;
    }

    // ---- Negotiation ----

    /**
     * Server side: pick the first permessage-deflate offer we can accept.
     *
     * @param headerValues the values of the client's Sec-WebSocket-Extensions headers, may be null
     * @return the negotiated extension, or null if the client didn't offer one we can accept
     */
    static PerMessageDeflate negotiateServer(List<String> headerValues) {
        if (headerValues == null) return null;
        for (Extension offer : parse(headerValues)) {
            if (!offer.name.equals(NAME) || offer.params == null) continue;
            boolean serverNoContextTakeover = false;
            int serverMaxWindowBits = 15;
            boolean requestedServerMaxWindowBits = false;
            boolean ok = true;
            for (Map.Entry<String, String> param : offer.params.entrySet()) {
                String value = param.getValue();
                switch (param.getKey()) {
                    case "server_no_context_takeover":
                    case "client_no_context_takeover":
                        if (value != null) ok = false;
                        if (param.getKey().equals("server_no_context_takeover")) serverNoContextTakeover = true;
                        break;
                    case "server_max_window_bits":
                        serverMaxWindowBits = parseWindowBits(value);
                        requestedServerMaxWindowBits = true;
                        if (serverMaxWindowBits < 0) ok = false;
                        break;
                    case "client_max_window_bits":
                        // The client supports us limiting its window. Our Inflater handles any window, so we don't.
                        if (value != null && parseWindowBits(value) < 0) ok = false;
                        break;
                    default:
                        ok = false;
                }
            }
            if (!ok) continue;
            StringBuilder response = new StringBuilder(NAME);
            if (serverNoContextTakeover) response.append("; server_no_context_takeover");
            if (requestedServerMaxWindowBits) response.append("; server_max_window_bits=").append(serverMaxWindowBits);
            return new PerMessageDeflate(response.toString(), serverNoContextTakeover, serverMaxWindowBits);
        }
        return null;
    }

    /**
     * Client side: check the server's response to {@link #CLIENT_OFFER}.
     *
     * @param headerValues the values of the server's Sec-WebSocket-Extensions headers, may be null or empty
     * @return the negotiated extension, or null if the server declined
     * @throws IOException if the server's response is invalid, which fails the handshake
     */
    static PerMessageDeflate negotiateClient(List<String> headerValues) throws IOException {
        if (headerValues == null || headerValues.isEmpty()) return null;
        List<Extension> extensions = parse(headerValues);
        if (extensions.isEmpty()) return null;
        if (extensions.size() != 1 || !extensions.get(0).name.equals(NAME) || extensions.get(0).params == null) {
            throw new IOException("Server accepted an extension that wasn't offered: " + headerValues);
        }
        boolean clientNoContextTakeover = false;
        int clientMaxWindowBits = 15;
        for (Map.Entry<String, String> param : extensions.get(0).params.entrySet()) {
            String value = param.getValue();
            switch (param.getKey()) {
                case "server_no_context_takeover":
                    if (value != null) throw invalid(headerValues);
                    break;
                case "client_no_context_takeover":
                    if (value != null) throw invalid(headerValues);
                    clientNoContextTakeover = true;
                    break;
                case "server_max_window_bits":
                    if (parseWindowBits(value) < 0) throw invalid(headerValues);
                    break;
                case "client_max_window_bits":
                    clientMaxWindowBits = parseWindowBits(value);
                    if (clientMaxWindowBits < 0) throw invalid(headerValues);
                    break;
                default:
                    throw invalid(headerValues);
            }
        }
        return new PerMessageDeflate(null, clientNoContextTakeover, clientMaxWindowBits);
    }

    private static IOException invalid(List<String> headerValues) {
        return new IOException("Invalid permessage-deflate response from server: " + headerValues);
    }

    /**
     * @return 8 to 15, or -1 if the value is missing or invalid
     */
    private static int parseWindowBits(String value) {
        if (value == null || value.isEmpty() || value.length() > 2) return -1;
        for (int i = 0; i < value.length(); i++) {
            if (value.charAt(i) < '0' || value.charAt(i) > '9') return -1;
        }
        int bits = Integer.parseInt(value);
        return bits >= 8 && bits <= 15 ? bits : -1;
    }

    private static final class Extension {
        final String name;
        /**
         * Parameter name to value (null for a parameter without value), or null if a parameter was repeated.
         */
        final Map<String, String> params;

        Extension(String name, Map<String, String> params) {
            this.name = name;
            this.params = params;
        }
    }

    private static List<Extension> parse(List<String> headerValues) {
        List<Extension> result = new ArrayList<>();
        for (String headerValue : headerValues) {
            if (headerValue == null) continue;
            for (String extension : headerValue.split(",")) {
                String[] parts = extension.split(";");
                String name = parts[0].trim().toLowerCase();
                if (name.isEmpty()) continue;
                Map<String, String> params = new HashMap<>();
                for (int i = 1; i < parts.length; i++) {
                    String part = parts[i].trim();
                    int eq = part.indexOf('=');
                    String key = (eq < 0 ? part : part.substring(0, eq)).trim().toLowerCase();
                    String value = eq < 0 ? null : part.substring(eq + 1).trim();
                    if (value != null && value.length() >= 2 && value.startsWith("\"") && value.endsWith("\"")) {
                        value = value.substring(1, value.length() - 1);
                    }
                    if (params == null || params.containsKey(key)) {
                        params = null; // repeated parameter, the offer is invalid
                    } else {
                        params.put(key, value);
                    }
                }
                result.add(new Extension(name, params));
            }
        }
        return result;
    }

    // ---- Compression ----

    /**
     * @return true if a message of this length may be compressed under the negotiated window size
     */
    boolean canCompress(int length) {
        return localMaxWindowBits >= 15 || length <= (1 << localMaxWindowBits);
    }

    /**
     * @return true if a message of unknown length may be compressed, see {@link #canCompress(int)}
     */
    boolean canCompressStream() {
        return localMaxWindowBits >= 15;
    }

    /**
     * Compress a whole message, or one fragment of a message.
     *
     * @param last true for a whole message or the last fragment
     * @return the compressed payload
     * @throws IOException if the connection has been closed
     */
    byte[] compress(byte[] data, int offset, int length, boolean last) throws IOException {
        synchronized (deflateLock) {
            if (ended) throw new IOException("WebSocket is closed");
            if (deflater == null) deflater = new Deflater(Deflater.DEFAULT_COMPRESSION, true);
            deflater.setInput(data, offset, length);
            ByteArrayOutputStream out = new ByteArrayOutputStream(Math.max(64, length / 2));
            byte[] buffer = new byte[Math.min(65536, Math.max(256, length + 64))];
            int n;
            do {
                n = deflater.deflate(buffer, 0, buffer.length, Deflater.SYNC_FLUSH);
                out.write(buffer, 0, n);
            } while (n == buffer.length || !deflater.needsInput());
            if (localNoContextTakeover && last) deflater.reset();
            byte[] result = out.toByteArray();
            // A sync flush ends with an empty stored block, whose last 4 bytes (00 00 ff ff) are left out at the end
            // of the message and added back by the receiver. With fragments, the message may end with an empty
            // fragment after a flushed one, so the marker is held back from each fragment and sent at the start of
            // the next one, where it is harmless, or dropped if the message ends.
            byte[] prefix = heldBackMarker ? TAIL : EMPTY;
            heldBackMarker = false;
            boolean endsWithMarker = endsWithMarker(result);
            int resultLength = endsWithMarker ? result.length - 4 : result.length;
            if (!last) {
                heldBackMarker = endsWithMarker;
                return concat(prefix, result, resultLength);
            }
            if (resultLength == 0 && prefix.length == 0 && !endsWithMarker) {
                // Nothing was output (zlib doesn't repeat a flush without new input) and no marker was held back, so
                // the stream is at a block boundary: a single 00 byte plus the receiver's marker is an empty block.
                return new byte[]{0x00};
            }
            if (!endsWithMarker) {
                // The held back marker, if any, is the end of the message: leave it out.
                return concat(EMPTY, result, resultLength);
            }
            return concat(prefix, result, resultLength);
        }
    }

    private static final byte[] EMPTY = new byte[0];
    /**
     * The last fragment ended with a sync flush marker that hasn't been sent yet. Guarded by deflateLock.
     */
    private boolean heldBackMarker;

    private static boolean endsWithMarker(byte[] b) {
        int n = b.length;
        return n >= 4 && b[n - 4] == 0 && b[n - 3] == 0 && b[n - 2] == (byte) 0xff && b[n - 1] == (byte) 0xff;
    }

    private static byte[] concat(byte[] prefix, byte[] data, int dataLength) {
        byte[] result = new byte[prefix.length + dataLength];
        System.arraycopy(prefix, 0, result, 0, prefix.length);
        System.arraycopy(data, 0, result, prefix.length, dataLength);
        return result;
    }

    /**
     * Thrown by {@link #decompress} when the output would exceed the limit.
     */
    static final class TooBigException extends Exception {
        TooBigException() {
            super(null, null, false, false);
        }
    }

    /**
     * Decompress one frame of a compressed message, appending the output to out.
     *
     * @param data  the frame payload
     * @param last  true for the final frame of the message
     * @param out   where the decompressed bytes go, should be empty
     * @param limit the maximum number of bytes this frame may decompress to
     * @throws DataFormatException if the data is not valid deflate data
     * @throws TooBigException     if the output would exceed the limit
     * @throws IOException         if the connection has been closed
     */
    void decompress(byte[] data, boolean last, ByteArrayOutputStream out, long limit)
            throws DataFormatException, TooBigException, IOException {
        synchronized (inflateLock) {
            if (ended) throw new IOException("WebSocket is closed");
            if (inflater == null) inflater = new Inflater(true);
            byte[] buffer = new byte[8192];
            inflate(data, buffer, out, limit);
            if (last) {
                if (!inflater.finished()) inflate(TAIL, buffer, out, limit);
                if (inflater.finished()) {
                    // The peer ended the deflate stream (BFINAL), the next message starts a new one.
                    inflater.reset();
                }
            }
        }
    }

    private void inflate(byte[] data, byte[] buffer, ByteArrayOutputStream out, long limit)
            throws DataFormatException, TooBigException {
        if (inflater.finished()) {
            if (data.length == 0) return;
            throw new DataFormatException("Data after the end of the deflate stream");
        }
        inflater.setInput(data);
        while (true) {
            int n = inflater.inflate(buffer);
            if (n > 0) {
                if (out.size() + (long) n > limit) throw new TooBigException();
                out.write(buffer, 0, n);
            } else if (inflater.finished() || inflater.needsInput()) {
                break;
            } else if (inflater.needsDictionary()) {
                throw new DataFormatException("Deflate stream needs a dictionary");
            }
        }
        if (inflater.finished() && inflater.getRemaining() > 0) {
            throw new DataFormatException("Data after the end of the deflate stream");
        }
    }

    /**
     * Free the native memory held by the compressor and decompressor.
     */
    void end() {
        synchronized (deflateLock) {
            synchronized (inflateLock) {
                ended = true;
                if (deflater != null) deflater.end();
                if (inflater != null) inflater.end();
                deflater = null;
                inflater = null;
            }
        }
    }
}
