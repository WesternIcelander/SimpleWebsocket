package io.siggi.simplewebsocket;

import io.siggi.http.HTTPRequest;
import io.siggi.http.HTTPResponder;
import io.siggi.http.HTTPServer;
import io.siggi.http.HTTPServerBuilder;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Helpers shared by the tests: raw frames, raw handshakes, a SiggiHTTP test server and TLS contexts.
 */
final class TestSupport {
    static final String SAMPLE_KEY = "dGhlIHNhbXBsZSBub25jZQ==";

    private TestSupport() {
    }

    static String repeat(String s, int count) {
        StringBuilder sb = new StringBuilder(s.length() * count);
        for (int i = 0; i < count; i++) sb.append(s);
        return sb.toString();
    }

    static byte[] concat(byte[]... parts) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] part : parts) out.write(part, 0, part.length);
        return out.toByteArray();
    }

    /**
     * A connected pair of plain sockets: [client side, server side].
     */
    static Socket[] socketPair() throws IOException {
        try (ServerSocket ss = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            Socket client = new Socket(InetAddress.getLoopbackAddress(), ss.getLocalPort());
            Socket server = ss.accept();
            return new Socket[]{client, server};
        }
    }

    /**
     * A connected pair of TLS sockets: [client side, server side], handshake done.
     */
    static Socket[] tlsSocketPair() throws Exception {
        try (SSLServerSocket ss = (SSLServerSocket) serverSslContext().getServerSocketFactory()
                .createServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            CompletableFuture<Socket> accepted = CompletableFuture.supplyAsync(() -> {
                try {
                    SSLSocket s = (SSLSocket) ss.accept();
                    s.startHandshake();
                    return s;
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
            SSLSocket client = (SSLSocket) clientSslContext().getSocketFactory().createSocket("localhost", ss.getLocalPort());
            client.startHandshake();
            return new Socket[]{client, accepted.get()};
        }
    }

    // ---- Raw frames ----

    /**
     * A frame with any first byte, masked with an all-zero key (so the payload stays readable) if masked.
     */
    static byte[] frame(int b0, boolean masked, byte[] payload) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(b0);
        int mask = masked ? 0x80 : 0;
        int len = payload.length;
        if (len < 126) {
            out.write(mask | len);
        } else if (len <= 65535) {
            out.write(mask | 126);
            out.write(len >> 8);
            out.write(len);
        } else {
            out.write(mask | 127);
            for (int i = 7; i >= 0; i--) out.write((int) ((long) len >>> (8 * i)));
        }
        if (masked) out.write(new byte[4], 0, 4);
        out.write(payload, 0, len);
        return out.toByteArray();
    }

    /**
     * A masked frame, as a client sends it.
     */
    static byte[] clientFrame(int b0, byte[] payload) {
        return frame(b0, true, payload);
    }

    static void send(Socket socket, byte[]... frames) throws IOException {
        OutputStream out = socket.getOutputStream();
        out.write(concat(frames));
        out.flush();
    }

    static final class Frame {
        final int b0;
        final byte[] payload;

        Frame(int b0, byte[] payload) {
            this.b0 = b0;
            this.payload = payload;
        }

        int opcode() {
            return b0 & 0x0f;
        }

        boolean fin() {
            return (b0 & 0x80) != 0;
        }

        boolean rsv1() {
            return (b0 & 0x40) != 0;
        }

        int closeCode() {
            if (opcode() != 8) throw new IllegalStateException("not a close frame: opcode " + opcode());
            return payload.length < 2 ? 1005 : ((payload[0] & 0xff) << 8) | (payload[1] & 0xff);
        }

        String closeReason() {
            return payload.length <= 2 ? "" : new String(payload, 2, payload.length - 2, StandardCharsets.UTF_8);
        }

        String text() {
            return new String(payload, StandardCharsets.UTF_8);
        }
    }

    /**
     * Read one frame, unmasking it if needed.
     *
     * @return the frame, or null at the end of the stream
     */
    static Frame readFrame(InputStream in) throws IOException {
        DataInputStream d = new DataInputStream(in);
        int b0 = d.read();
        if (b0 == -1) return null;
        int b1 = d.readUnsignedByte();
        long len = b1 & 0x7f;
        if (len == 126) len = d.readUnsignedShort();
        else if (len == 127) len = d.readLong();
        byte[] mask = null;
        if ((b1 & 0x80) != 0) {
            mask = new byte[4];
            d.readFully(mask);
        }
        byte[] payload = new byte[(int) len];
        d.readFully(payload);
        if (mask != null) for (int i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
        return new Frame(b0, payload);
    }

    // ---- Raw handshake ----

    static final class RawConnection implements AutoCloseable {
        final Socket socket;
        final String response;

        RawConnection(Socket socket, String response) {
            this.socket = socket;
            this.response = response;
        }

        String statusLine() {
            return response.substring(0, response.indexOf("\r\n"));
        }

        Frame readFrame() throws IOException {
            return TestSupport.readFrame(socket.getInputStream());
        }

        void send(byte[]... frames) throws IOException {
            TestSupport.send(socket, frames);
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }

    /**
     * Send a handshake request with the sample key, plus extra header lines and anything to send right after, and
     * read the response headers.
     */
    static RawConnection rawConnect(int port, String path, String extraHeaders, byte[] sendAfter) throws IOException {
        Socket s = new Socket(InetAddress.getLoopbackAddress(), port);
        s.setSoTimeout(5000);
        String request = "GET " + path + " HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"
                + "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: " + SAMPLE_KEY + "\r\n"
                + (extraHeaders == null ? "" : extraHeaders) + "\r\n";
        OutputStream out = s.getOutputStream();
        out.write(concat(request.getBytes(StandardCharsets.ISO_8859_1), sendAfter == null ? new byte[0] : sendAfter));
        out.flush();
        return new RawConnection(s, readHttpHead(s.getInputStream()));
    }

    static RawConnection rawConnect(int port, String path, String extraHeaders) throws IOException {
        return rawConnect(port, path, extraHeaders, null);
    }

    static RawConnection rawConnect(int port) throws IOException {
        return rawConnect(port, "/", null, null);
    }

    /**
     * Read an HTTP status line and headers, up to and including the empty line.
     */
    static String readHttpHead(InputStream in) throws IOException {
        StringBuilder sb = new StringBuilder();
        int state = 0;
        int c;
        while (state < 4 && (c = in.read()) != -1) {
            sb.append((char) c);
            state = (c == (state % 2 == 0 ? '\r' : '\n')) ? state + 1 : (c == '\r' ? 1 : 0);
        }
        return sb.toString();
    }

    // ---- Test server ----

    interface Handler {
        void handle(HTTPRequest request) throws Exception;
    }

    /**
     * A SiggiHTTP server on a random loopback port, dispatching on the request path.
     */
    static final class TestServer implements AutoCloseable {
        private final ServerSocket serverSocket;
        private final Map<String, Handler> handlers = new ConcurrentHashMap<>();

        TestServer() throws IOException {
            HTTPServer server = new HTTPServerBuilder().build();
            server.responderRegistry.register("/", new HTTPResponder() {
                @Override
                public void respond(HTTPRequest request) throws Exception {
                    Handler handler = handlers.get(request.url);
                    if (handler == null) {
                        request.response.setHeader("404 Not Found");
                        request.response.contentLength(0);
                        request.response.sendHeaders();
                        return;
                    }
                    handler.handle(request);
                }
            }, true, false);
            serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
            Thread acceptor = new Thread(() -> {
                try {
                    while (true) server.handle(serverSocket.accept());
                } catch (IOException e) {
                    // closed
                }
            }, "TestServer-accept");
            acceptor.setDaemon(true);
            acceptor.start();
        }

        TestServer on(String path, Handler handler) {
            handlers.put(path, handler);
            return this;
        }

        int port() {
            return serverSocket.getLocalPort();
        }

        URI uri(String path) {
            return URI.create("ws://127.0.0.1:" + port() + path);
        }

        @Override
        public void close() throws IOException {
            serverSocket.close();
        }
    }

    /**
     * A handler that echoes text messages with "echo:" in front, in blocking mode.
     */
    static Handler echo(WebSocketAcceptor acceptor) {
        return request -> {
            SimpleWebsocket ws = acceptor.accept(request);
            try {
                WebSocketMessage m;
                while ((m = ws.read()) != null) {
                    if (m.isText()) ws.send(WebSocketMessage.create("echo:" + m.getText()));
                    else if (m.isBinary()) ws.send(WebSocketMessage.create(m.getBytes()));
                }
            } catch (IOException e) {
                ws.close();
            }
        };
    }

    // ---- TLS ----

    private static KeyStore keyStore() throws Exception {
        KeyStore ks = KeyStore.getInstance("PKCS12");
        try (InputStream in = TestSupport.class.getResourceAsStream("/test-keystore.p12")) {
            ks.load(in, "changeit".toCharArray());
        }
        return ks;
    }

    /**
     * Server context with a self-signed certificate for "localhost" (not 127.0.0.1).
     */
    static SSLContext serverSslContext() throws Exception {
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(keyStore(), "changeit".toCharArray());
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(kmf.getKeyManagers(), null, null);
        return ctx;
    }

    /**
     * Client context that trusts the test certificate.
     */
    static SSLContext clientSslContext() throws Exception {
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(keyStore());
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(null, tmf.getTrustManagers(), null);
        return ctx;
    }
}
