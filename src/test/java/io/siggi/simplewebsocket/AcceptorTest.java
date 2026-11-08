package io.siggi.simplewebsocket;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.util.Arrays;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static io.siggi.simplewebsocket.TestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * The server side of the handshake: WebSocketAcceptor and its options.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class AcceptorTest {

    @Test
    void acceptsAndEchoes() throws Exception {
        try (TestServer server = new TestServer()) {
            server.on("/", req -> {
                if (!SimpleWebsocket.isWebsocketRequest(req)) {
                    try {
                        SimpleWebsocket.accept(req);
                        fail("accept() must refuse a plain request");
                    } catch (IOException expected) {
                        req.response.setHeader("400 Bad Request");
                        req.response.contentLength(0);
                        req.response.sendHeaders();
                    }
                    return;
                }
                echo(new WebSocketAcceptor()).handle(req);
            });
            SimpleWebsocket c = SimpleWebsocket.connect(server.uri("/"));
            c.send(WebSocketMessage.create("hi"));
            assertEquals("echo:hi", c.read().getText());
            c.close();

            // Firefox sends "Connection: keep-alive, Upgrade"
            try (RawConnection r = rawConnectWith(server.port(), "keep-alive, Upgrade")) {
                assertTrue(r.statusLine().contains(" 101 "), r.statusLine());
                assertTrue(r.response.contains("Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo="));
            }
            try (java.net.Socket s = new java.net.Socket("127.0.0.1", server.port())) {
                s.getOutputStream().write("GET / HTTP/1.1\r\nHost: x\r\n\r\n".getBytes());
                String head = readHttpHead(s.getInputStream());
                assertTrue(head.startsWith("HTTP/1.1 400"), head);
            }
        }
    }

    private static RawConnection rawConnectWith(int port, String connectionHeader) throws IOException {
        java.net.Socket s = new java.net.Socket("127.0.0.1", port);
        s.setSoTimeout(5000);
        s.getOutputStream().write(("GET / HTTP/1.1\r\nHost: x\r\nConnection: " + connectionHeader
                + "\r\nUpgrade: WebSocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: " + SAMPLE_KEY + "\r\n\r\n").getBytes());
        return new RawConnection(s, readHttpHead(s.getInputStream()));
    }

    @Test
    void unsupportedVersionGets426() throws Exception {
        BlockingQueue<String> errors = new LinkedBlockingQueue<>();
        try (TestServer server = new TestServer()) {
            server.on("/", req -> {
                try {
                    SimpleWebsocket.accept(req).close();
                    errors.add("none");
                } catch (IOException e) {
                    errors.add(e.getMessage());
                }
            });
            for (String version : new String[]{"8", null}) {
                java.net.Socket s = new java.net.Socket("127.0.0.1", server.port());
                s.getOutputStream().write(("GET / HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"
                        + (version == null ? "" : "Sec-WebSocket-Version: " + version + "\r\n")
                        + "Sec-WebSocket-Key: " + SAMPLE_KEY + "\r\n\r\n").getBytes());
                String head = readHttpHead(s.getInputStream());
                assertTrue(head.startsWith("HTTP/1.1 426 "), head);
                assertTrue(head.contains("Sec-WebSocket-Version: 13"));
                assertEquals("Unsupported WebSocket version: " + version, errors.poll(3, TimeUnit.SECONDS));
                s.close();
            }
        }
    }

    @Test
    void settingsAreApplied() throws Exception {
        WebSocketAcceptor acceptor = new WebSocketAcceptor().setMaxMessageSize(1000).setMaxPayloadLength(500)
                .setReadTimeout(7000).setWriteTimeout(8000).setMaxQueuedBytes(9000).setPingInterval(1234)
                .setHandleIncomingPingsAutomatically(false);
        BlockingQueue<SimpleWebsocket> accepted = new LinkedBlockingQueue<>();
        try (TestServer server = new TestServer()) {
            server.on("/", req -> {
                SimpleWebsocket ws = acceptor.accept(req);
                accepted.add(ws);
                while (ws.read() != null) {
                }
            });
            SimpleWebsocket c = SimpleWebsocket.connect(server.uri("/"));
            SimpleWebsocket s = accepted.poll(3, TimeUnit.SECONDS);
            assertEquals(1000, s.getMaxMessageSize());
            assertEquals(500, s.getMaxPayloadLength());
            assertEquals(7000, s.getReadTimeout());
            assertEquals(8000, s.getWriteTimeout());
            assertEquals(9000, s.getMaxQueuedBytes());
            assertEquals(1234, s.getPingInterval());
            assertFalse(s.isHandlingIncomingPingsAutomatically());
            c.send(WebSocketMessage.create(new byte[501]));
            WebSocketMessage r = c.read();
            assertEquals(1009, r.getCloseStatusCode(), "the frame limit applies");
        }
    }

    @Test
    void subprotocolSelection() throws Exception {
        WebSocketAcceptor acceptor = new WebSocketAcceptor().setSubprotocols("v2.chat", "v1.chat");
        BlockingQueue<SimpleWebsocket> accepted = new LinkedBlockingQueue<>();
        try (TestServer server = new TestServer()) {
            server.on("/", req -> {
                SimpleWebsocket ws = acceptor.accept(req);
                accepted.add(ws);
                while (ws.read() != null) {
                }
            });
            String[][] cases = {{"v1.chat,v2.chat", "v2.chat"}, {"v1.chat", "v1.chat"}, {"other", null}, {null, null}};
            for (String[] c : cases) {
                WebSocketConnector connector = new WebSocketConnector();
                if (c[0] != null) connector.setSubprotocols(c[0].split(","));
                SimpleWebsocket client = connector.connect(server.uri("/"));
                SimpleWebsocket s = accepted.poll(3, TimeUnit.SECONDS);
                assertEquals(c[1], client.getSubprotocol(), "offered " + c[0]);
                assertEquals(c[1], s.getSubprotocol(), "offered " + c[0]);
                client.close();
            }
            try (RawConnection r = rawConnect(server.port(), "/",
                    "Sec-WebSocket-Protocol: foo\r\nSec-WebSocket-Protocol: v1.chat, bar\r\n")) {
                assertTrue(r.response.contains("Sec-WebSocket-Protocol: v1.chat\r\n"), "repeated headers combined");
            }
        }
    }

    @Test
    void handshakeHeadersAndConnectionInfo() throws Exception {
        BlockingQueue<SimpleWebsocket> accepted = new LinkedBlockingQueue<>();
        try (TestServer server = new TestServer()) {
            server.on("/", req -> {
                req.response.setHeader("X-Custom", "hello");
                req.response.addHeader("Set-Cookie", "a=1");
                req.response.addHeader("Set-Cookie", "b=2");
                SimpleWebsocket ws = SimpleWebsocket.accept(req);
                accepted.add(ws);
                while (ws.read() != null) {
                }
            });
            SimpleWebsocket c = SimpleWebsocket.connect(server.uri("/"), new WebsocketHeaders().setHeader("X-Client-Thing", "42"));
            SimpleWebsocket s = accepted.poll(3, TimeUnit.SECONDS);
            assertEquals("hello", c.getHandshakeHeader("x-custom"));
            assertEquals(Arrays.asList("a=1", "b=2"), c.getHandshakeHeaders().get("SET-COOKIE"));
            assertNull(c.getHandshakeHeader("X-Missing"));
            assertEquals("42", s.getHandshakeHeader("x-client-thing"));
            assertEquals("Siggi-SimpleWebsocketClient", s.getHandshakeHeader("user-agent"));
            assertThrows(UnsupportedOperationException.class, () -> c.getHandshakeHeaders().put("x", null));

            assertEquals(c.getLocalAddress(), s.getRemoteAddress());
            assertEquals(c.getRemoteAddress(), s.getLocalAddress());
            assertTrue(c.isClient());
            assertFalse(s.isClient());
            assertFalse(c.isSecure());
            assertTrue(c.isOpen() && s.isOpen());
            c.close();
            while (c.read() != null) {
            }
            assertFalse(c.isOpen());
            Thread.sleep(200);
            assertFalse(s.isOpen());
            assertNotNull(s.getRemoteAddress(), "still available after closing");
        }
    }

    @Test
    void originChecks() throws Exception {
        try (TestServer server = new TestServer()) {
            WebSocketAcceptor any = new WebSocketAcceptor();
            WebSocketAcceptor same = new WebSocketAcceptor().setRequireSameOrigin(true);
            WebSocketAcceptor list = new WebSocketAcceptor().setAllowedOrigins("https://App.example.com/", "http://localhost:8080", "http://other:80");
            WebSocketAcceptor strict = new WebSocketAcceptor().setRequireSameOrigin(true).setAllowMissingOrigin(false);
            WebSocketAcceptor custom = new WebSocketAcceptor().setOriginChecker(o -> o.endsWith(".trusted.org"));
            server.on("/any", req -> any.accept(req).close()).on("/same", req -> same.accept(req).close())
                    .on("/list", req -> list.accept(req).close()).on("/strict", req -> strict.accept(req).close())
                    .on("/custom", req -> custom.accept(req).close());
            String[][] cases = {
                    {"/any", "https://evil.com", "x", "101"},
                    {"/same", "https://example.com", "example.com", "101"},
                    {"/same", "http://EXAMPLE.com:3000", "example.com:8443", "101"},
                    {"/same", "https://evil.com", "example.com", "403"},
                    {"/same", "https://example.com.evil.com", "example.com", "403"},
                    {"/same", "https://example.com", "127.0.0.1\r\nX-Forwarded-Host: example.com, proxy", "101"},
                    {"/same", "null", "example.com", "403"},
                    {"/same", "not a uri", "example.com", "403"},
                    {"/same", null, "example.com", "101"},
                    {"/strict", null, "example.com", "403"},
                    {"/list", "https://app.example.com:443", "x", "101"},
                    {"/list", "http://localhost:8080", "x", "101"},
                    {"/list", "http://localhost:8081", "x", "403"},
                    {"/custom", "https://a.trusted.org", "x", "101"},
                    {"/custom", "https://trusted.org.evil", "x", "403"},
                    {"/same", "https://[::1]:9000", "[::1]:1234", "101"},
                    {"/same", "https://[::1]:9000", "[::2]:1234", "403"},
                    {"/same", "https://[::1]:9000", "[::1", "403"},
                    {"/list", "http://localhost:80", "x", "403"},
            };
            for (String[] c : cases) {
                java.net.Socket s = new java.net.Socket("127.0.0.1", server.port());
                s.getOutputStream().write(("GET " + c[0] + " HTTP/1.1\r\nHost: " + c[2]
                        + "\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: "
                        + SAMPLE_KEY + "\r\n" + (c[1] == null ? "" : "Origin: " + c[1] + "\r\n") + "\r\n").getBytes());
                String head = readHttpHead(s.getInputStream());
                assertTrue(head.startsWith("HTTP/1.1 " + c[3]), Arrays.toString(c) + " -> " + head);
                s.close();
            }
        }
    }

    @Test
    void rejectionAfterTheResponseWasStarted() throws Exception {
        // If the application already sent the response headers, the 403 or 426 can't be sent, but accept() still fails.
        BlockingQueue<String> errors = new LinkedBlockingQueue<>();
        WebSocketAcceptor strict = new WebSocketAcceptor().setAllowedOrigins("https://good.example");
        try (TestServer server = new TestServer()) {
            server.on("/", req -> {
                req.response.setHeader("200 OK");
                req.response.contentLength(0);
                req.response.sendHeaders();
                try {
                    strict.accept(req);
                } catch (IOException e) {
                    errors.add(e.getMessage());
                }
            });
            try (RawConnection r = rawConnect(server.port(), "/", "Origin: https://evil.example\r\n")) {
                assertTrue(r.statusLine().contains(" 200 "));
            }
            assertTrue(errors.poll(3, TimeUnit.SECONDS).startsWith("WebSocket origin not allowed"));
            java.net.Socket s = new java.net.Socket("127.0.0.1", server.port());
            s.getOutputStream().write(("GET / HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"
                    + "Sec-WebSocket-Version: 7\r\nSec-WebSocket-Key: " + SAMPLE_KEY + "\r\n\r\n").getBytes());
            assertTrue(readHttpHead(s.getInputStream()).contains(" 200 "));
            assertTrue(errors.poll(3, TimeUnit.SECONDS).startsWith("Unsupported WebSocket version"));
            s.close();
        }
    }
}
