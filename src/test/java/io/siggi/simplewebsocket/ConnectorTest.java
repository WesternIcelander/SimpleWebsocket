package io.siggi.simplewebsocket;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import javax.net.ssl.SSLServerSocket;
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static io.siggi.simplewebsocket.TestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * The client side: WebSocketConnector, against real and misbehaving servers.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class ConnectorTest {

    /**
     * A fake server that reads the request head, then lets the function write whatever it wants.
     *
     * @param response gets the request head, returns the response bytes (or null to send nothing)
     */
    private static ServerSocket fakeServer(Function<String, byte[]> response) throws IOException {
        ServerSocket ss = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        Thread t = new Thread(() -> {
            try {
                while (true) {
                    Socket s = ss.accept();
                    new Thread(() -> {
                        try {
                            String head = readHttpHead(s.getInputStream());
                            byte[] r = response.apply(head);
                            if (r != null) s.getOutputStream().write(r);
                            Thread.sleep(2000);
                            s.close();
                        } catch (Exception ignored) {
                        }
                    }).start();
                }
            } catch (IOException ignored) {
            }
        });
        t.setDaemon(true);
        t.start();
        return ss;
    }

    private static String keyFrom(String head) {
        for (String line : head.split("\r\n")) {
            if (line.toLowerCase().startsWith("sec-websocket-key:")) return line.substring(18).trim();
        }
        return null;
    }

    /**
     * A valid 101 response for the request, plus extra header lines.
     */
    private static byte[] switching(String head, String extraHeaders) {
        return ("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: "
                + Util.generateExpectedResponse(keyFrom(head)) + "\r\n" + extraHeaders + "\r\n").getBytes(StandardCharsets.ISO_8859_1);
    }

    private static IOException connectFails(ServerSocket server) {
        return assertThrows(IOException.class, () -> new WebSocketConnector().setHandshakeTimeout(3000)
                .connect(URI.create("ws://127.0.0.1:" + server.getLocalPort() + "/")));
    }

    @Test
    void requestLineKeepsPathAndQuery() throws Exception {
        BlockingQueue<String> requests = new LinkedBlockingQueue<>();
        try (ServerSocket ss = fakeServer(head -> {
            requests.add(head.substring(0, head.indexOf("\r\n")));
            return null;
        })) {
            String[][] cases = {{"/a/b?x=1#frag", "GET /a/b?x=1 HTTP/1.1"}, {"?x=1", "GET /?x=1 HTTP/1.1"},
                    {"", "GET / HTTP/1.1"}, {"/p%20q?y=%2F", "GET /p%20q?y=%2F HTTP/1.1"}};
            for (String[] c : cases) {
                assertThrows(IOException.class, () -> new WebSocketConnector().setHandshakeTimeout(300)
                        .connect(URI.create("ws://127.0.0.1:" + ss.getLocalPort() + c[0])));
                assertEquals(c[1], requests.poll(3, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void invalidUris() {
        WebSocketConnector c = new WebSocketConnector();
        assertThrows(IllegalArgumentException.class, () -> c.connect(URI.create("http://example.com/")));
        assertThrows(IllegalArgumentException.class, () -> c.connect(URI.create("/relative")));
        assertThrows(IllegalArgumentException.class, () -> c.connect(URI.create("ws:///nohost")));
    }

    @Test
    void misbehavingServers() throws Exception {
        try (ServerSocket hangUp = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            new Thread(() -> {
                try (Socket s = hangUp.accept()) {
                    readHttpHead(s.getInputStream()); // read the request, so closing sends FIN rather than a reset
                } catch (IOException ignored) {
                }
            }).start();
            assertEquals("Connection closed during WebSocket handshake", connectFails(hangUp).getMessage());
        }
        try (ServerSocket s = fakeServer(head -> "SSH-2.0-OpenSSH\r\n\r\n".getBytes())) {
            assertTrue(connectFails(s).getMessage().startsWith("Not an HTTP response"));
        }
        try (ServerSocket s = fakeServer(head -> "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: wrong\r\n\r\n".getBytes())) {
            assertEquals("Server does not support WebSocket", connectFails(s).getMessage());
        }
        try (ServerSocket s = fakeServer(head -> ("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: "
                + Util.generateExpectedResponse(keyFrom(head)) + "\r\n\r\n").getBytes())) {
            assertEquals("Server does not support WebSocket", connectFails(s).getMessage(), "missing Upgrade header");
        }
        try (ServerSocket s = fakeServer(head -> switching(head, "Sec-WebSocket-Protocol: sneaky\r\n"))) {
            assertTrue(connectFails(s).getMessage().contains("subprotocol that wasn't offered"));
        }
        try (ServerSocket s = fakeServer(head -> switching(head, "Sec-WebSocket-Extensions: x-unknown\r\n"))) {
            assertTrue(connectFails(s).getMessage().contains("wasn't offered"));
            assertThrows(IOException.class, () -> new WebSocketConnector().setAllowIncomingCompression(false)
                    .connect(URI.create("ws://127.0.0.1:" + s.getLocalPort() + "/")), "nothing offered");
        }
        try (ServerSocket s = fakeServer(head -> switching(head, "Sec-WebSocket-Extensions: permessage-deflate; bogus\r\n"))) {
            assertTrue(connectFails(s).getMessage().contains("Invalid permessage-deflate response"));
        }
        // endless header line, endless headers
        for (String filler : new String[]{repeat("a", 70000), repeat("X-A: b\r\n", 200)}) {
            try (ServerSocket s = fakeServer(head -> ("HTTP/1.1 101 Switching Protocols\r\nX-Long: " + filler).getBytes())) {
                String msg = connectFails(s).getMessage();
                assertTrue(msg.contains("Line too long") || msg.contains("Too many headers"), msg);
            }
        }
        try (ServerSocket s = fakeServer(head -> "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".getBytes())) {
            assertEquals("WebSocket handshake failed: HTTP/1.1 404 Not Found", connectFails(s).getMessage());
        }
    }

    @Test
    void handshakeTimeoutIsADeadline() throws Exception {
        try (ServerSocket silent = fakeServer(head -> null)) {
            long t0 = System.currentTimeMillis();
            assertThrows(SocketTimeoutException.class, () -> new WebSocketConnector().setHandshakeTimeout(500)
                    .connect(URI.create("ws://127.0.0.1:" + silent.getLocalPort() + "/")));
            long took = System.currentTimeMillis() - t0;
            assertTrue(took >= 450 && took < 1500, took + "ms");
        }
        try (ServerSocket drip = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            new Thread(() -> {
                try (Socket s = drip.accept()) {
                    readHttpHead(s.getInputStream());
                    OutputStream o = s.getOutputStream();
                    for (char ch : ("HTTP/1.1 101 Switching Protocols\r\nX: " + repeat("a", 100)).toCharArray()) {
                        o.write(ch);
                        o.flush();
                        Thread.sleep(50);
                    }
                } catch (Exception ignored) {
                }
            }).start();
            long t0 = System.currentTimeMillis();
            assertThrows(SocketTimeoutException.class, () -> new WebSocketConnector().setHandshakeTimeout(1000)
                    .connect(URI.create("ws://127.0.0.1:" + drip.getLocalPort() + "/")));
            long took = System.currentTimeMillis() - t0;
            assertTrue(took >= 950 && took < 2000, "a slow server can't stretch it: " + took + "ms");
        }
    }

    @Test
    void connectTimeout() {
        // 10.255.255.1 is not routable, so the connection attempt hangs until the timeout.
        long t0 = System.currentTimeMillis();
        assertThrows(IOException.class, () -> new WebSocketConnector().setConnectTimeout(300).setHandshakeTimeout(0)
                .connect(URI.create("ws://10.255.255.1:81/")));
        assertTrue(System.currentTimeMillis() - t0 < 3000);
    }

    @Test
    void redirects() throws Exception {
        BlockingQueue<String> seen = new LinkedBlockingQueue<>();
        try (TestServer server = new TestServer()) {
            server.on("/old", req -> {
                req.response.setHeader("302 Found");
                req.response.setHeader("Location", "/new%20path?x=1");
            }).on("/loop", req -> {
                req.response.setHeader("302 Found");
                req.response.setHeader("Location", "/loop");
            }).on("/otherhost", req -> {
                req.response.setHeader("307 Temporary Redirect");
                req.response.setHeader("Location", "http://localhost:" + req.getLocalAddress().getPort() + "/new%20path");
            }).on("/bad", req -> {
                req.response.setHeader("302 Found");
                req.response.setHeader("Location", "ftp://example.com/");
            }).on("/new path", req -> {
                seen.add("auth=" + req.getHeader("Authorization") + " cookie=" + req.getHeader("Cookie") + " q=" + req.get.get("x"));
                echo(new WebSocketAcceptor()).handle(req);
            });
            IOException off = assertThrows(IOException.class, () -> SimpleWebsocket.connect(server.uri("/old")));
            assertTrue(off.getMessage().contains("302 Found") && off.getMessage().contains("setMaxRedirects"), off.getMessage());

            WebsocketHeaders h = new WebsocketHeaders().setHeader("Authorization", "Bearer secret").setHeader("Cookie", "c=1");
            WebSocketConnector follow = new WebSocketConnector().setMaxRedirects(3);
            SimpleWebsocket c = follow.connect(server.uri("/old"), h);
            c.send(WebSocketMessage.create("hi"));
            assertEquals("echo:hi", c.read().getText());
            assertEquals("auth=Bearer secret cookie=c=1 q=1", seen.poll(3, TimeUnit.SECONDS));
            c.close();

            follow.connect(server.uri("/otherhost"), h).close();
            assertEquals("auth=null cookie=null q=null", seen.poll(3, TimeUnit.SECONDS), "credentials not sent to another host");

            assertTrue(assertThrows(IOException.class, () -> follow.connect(server.uri("/loop"))).getMessage().contains("302"));
            assertTrue(assertThrows(IOException.class, () -> follow.connect(server.uri("/bad"))).getMessage().contains("Unsupported redirect"));
        }
        // a wss server redirecting to plain ws is refused
        try (SSLServerSocket ss = (SSLServerSocket) serverSslContext().getServerSocketFactory().createServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            new Thread(() -> {
                try (Socket s = ss.accept()) {
                    readHttpHead(s.getInputStream());
                    s.getOutputStream().write("HTTP/1.1 301 Moved Permanently\r\nLocation: http://localhost/\r\nContent-Length: 0\r\n\r\n".getBytes());
                    s.getOutputStream().flush();
                    Thread.sleep(1000);
                } catch (Exception ignored) {
                }
            }).start();
            IOException e = assertThrows(IOException.class, () -> new WebSocketConnector().setSslContext(clientSslContext())
                    .setMaxRedirects(1).connect(URI.create("wss://localhost:" + ss.getLocalPort() + "/")));
            assertTrue(e.getMessage().contains("Refusing to follow a redirect from wss"), e.getMessage());
        }
    }

    @Test
    void tlsOptions() throws Exception {
        try (SSLServerSocket ss = (SSLServerSocket) serverSslContext().getServerSocketFactory().createServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            Thread t = new Thread(() -> {
                while (true) {
                    try {
                        Socket s = ss.accept();
                        new Thread(() -> serveEcho(s)).start();
                    } catch (IOException e) {
                        return;
                    }
                }
            });
            t.setDaemon(true);
            t.start();
            int port = ss.getLocalPort();
            assertThrows(IOException.class, () -> SimpleWebsocket.connect(URI.create("wss://localhost:" + port + "/")),
                    "the default trust store rejects the self-signed certificate");
            WebSocketConnector trusting = new WebSocketConnector().setSslContext(clientSslContext());
            SimpleWebsocket c = trusting.connect(URI.create("wss://localhost:" + port + "/"));
            assertTrue(c.isSecure());
            c.send(WebSocketMessage.create("hi"));
            assertEquals("hi", c.read().getText());
            c.close();
            assertThrows(IOException.class, () -> trusting.connect(URI.create("wss://127.0.0.1:" + port + "/")),
                    "the certificate is for localhost, not 127.0.0.1");
            c = new WebSocketConnector().setSslContext(clientSslContext()).setHostnameVerification(false)
                    .connect(URI.create("wss://127.0.0.1:" + port + "/"));
            c.send(WebSocketMessage.create("x"));
            assertEquals("x", c.read().getText());
            c.close();
        }
    }

    private static void serveEcho(Socket s) {
        try {
            String head = readHttpHead(s.getInputStream());
            s.getOutputStream().write(switching(head, ""));
            SimpleWebsocket ws = new SimpleWebsocket(s, false);
            WebSocketMessage m;
            while ((m = ws.read()) != null) if (m.isText()) ws.send(WebSocketMessage.create(m.getText()));
        } catch (IOException ignored) {
        }
    }

    @Test
    void proxies() throws Exception {
        try (TestServer server = new TestServer()) {
            server.on("/x", echo(new WebSocketAcceptor()));
            int port = server.port();

            AtomicReference<String> proxyAuth = new AtomicReference<>();
            try (ServerSocket proxy = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
                daemon(() -> {
                    while (true) {
                        Socket client = proxy.accept();
                        new Thread(() -> httpProxy(client, proxyAuth)).start();
                    }
                });
                Proxy httpProxy = new Proxy(Proxy.Type.HTTP, new InetSocketAddress("127.0.0.1", proxy.getLocalPort()));
                SimpleWebsocket c = new WebSocketConnector().setProxy(httpProxy).setProxyAuthorization("Basic dXNlcjpwYXNz")
                        .connect(URI.create("ws://localhost:" + port + "/x"));
                c.send(WebSocketMessage.create("via http proxy"));
                assertEquals("echo:via http proxy", c.read().getText());
                assertEquals("Basic dXNlcjpwYXNz", proxyAuth.get());
                c.close();
                IOException e = assertThrows(IOException.class, () -> new WebSocketConnector().setProxy(httpProxy)
                        .connect(URI.create("ws://localhost:" + port + "/x")));
                assertTrue(e.getMessage().contains("407"), e.getMessage());
                Proxy unresolved = new Proxy(Proxy.Type.HTTP, InetSocketAddress.createUnresolved("localhost", proxy.getLocalPort()));
                new WebSocketConnector().setProxy(unresolved).setProxyAuthorization("x")
                        .connect(URI.create("ws://localhost:" + port + "/x")).close();
            }
            try (ServerSocket closing = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
                daemon(() -> {
                    while (true) {
                        try (Socket s = closing.accept()) {
                            readHttpHead(s.getInputStream());
                        }
                    }
                });
                IOException e = assertThrows(IOException.class, () -> new WebSocketConnector()
                        .setProxy(new Proxy(Proxy.Type.HTTP, new InetSocketAddress("127.0.0.1", closing.getLocalPort())))
                        .connect(URI.create("ws://localhost:" + port + "/x")));
                assertEquals("Proxy closed the connection", e.getMessage());
            }

            AtomicReference<String> socksTarget = new AtomicReference<>();
            try (ServerSocket socks = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
                daemon(() -> {
                    while (true) {
                        Socket client = socks.accept();
                        new Thread(() -> socks5(client, socksTarget)).start();
                    }
                });
                SimpleWebsocket c = new WebSocketConnector()
                        .setProxy(new Proxy(Proxy.Type.SOCKS, new InetSocketAddress("127.0.0.1", socks.getLocalPort())))
                        .connect(URI.create("ws://localhost:" + port + "/x"));
                c.send(WebSocketMessage.create("via socks"));
                assertEquals("echo:via socks", c.read().getText());
                assertEquals("localhost:" + port, socksTarget.get(), "the proxy resolves the host name");
                c.close();
            }
        }
    }

    interface ThrowingRunnable {
        void run() throws Exception;
    }

    private static void daemon(ThrowingRunnable r) {
        Thread t = new Thread(() -> {
            try {
                r.run();
            } catch (Exception ignored) {
            }
        });
        t.setDaemon(true);
        t.start();
    }

    private static void pump(InputStream in, OutputStream out) {
        daemon(() -> {
            byte[] b = new byte[8192];
            int n;
            try {
                while ((n = in.read(b)) > 0) {
                    out.write(b, 0, n);
                    out.flush();
                }
            } finally {
                out.close();
            }
        });
    }

    private static void httpProxy(Socket client, AtomicReference<String> auth) {
        try {
            BufferedInputStream in = new BufferedInputStream(client.getInputStream());
            String first = null;
            String authorization = null;
            ByteArrayOutputStream line = new ByteArrayOutputStream();
            while (true) {
                int ch = in.read();
                if (ch == '\n') {
                    String l = line.toString("ISO-8859-1").trim();
                    line.reset();
                    if (first == null) first = l;
                    else if (l.isEmpty()) break;
                    else if (l.toLowerCase().startsWith("proxy-authorization:")) authorization = l.substring(20).trim();
                } else {
                    line.write(ch);
                }
            }
            if (authorization == null) {
                client.getOutputStream().write("HTTP/1.1 407 Proxy Authentication Required\r\n\r\n".getBytes());
                client.close();
                return;
            }
            auth.set(authorization);
            String[] hostPort = first.split(" ")[1].split(":");
            Socket upstream = new Socket(hostPort[0], Integer.parseInt(hostPort[1]));
            client.getOutputStream().write("HTTP/1.1 200 Connection established\r\n\r\n".getBytes());
            pump(in, upstream.getOutputStream());
            pump(upstream.getInputStream(), client.getOutputStream());
        } catch (IOException ignored) {
        }
    }

    private static void socks5(Socket client, AtomicReference<String> target) {
        try {
            DataInputStream in = new DataInputStream(client.getInputStream());
            OutputStream out = client.getOutputStream();
            in.readUnsignedByte();
            in.readFully(new byte[in.readUnsignedByte()]);
            out.write(new byte[]{5, 0});
            in.readUnsignedByte();
            in.readUnsignedByte();
            in.readUnsignedByte();
            int addressType = in.readUnsignedByte();
            String host;
            if (addressType == 3) {
                byte[] name = new byte[in.readUnsignedByte()];
                in.readFully(name);
                host = new String(name, StandardCharsets.US_ASCII);
            } else {
                byte[] address = new byte[addressType == 1 ? 4 : 16];
                in.readFully(address);
                host = InetAddress.getByAddress(address).getHostAddress();
            }
            int port = in.readUnsignedShort();
            target.set(host + ":" + port);
            Socket upstream = new Socket(host, port);
            out.write(new byte[]{5, 0, 0, 1, 0, 0, 0, 0, 0, 0});
            pump(in, upstream.getOutputStream());
            pump(upstream.getInputStream(), out);
        } catch (IOException ignored) {
        }
    }

    @Test
    void ipv6Literal() throws Exception {
        ServerSocket ss;
        try {
            ss = new ServerSocket(0, 50, InetAddress.getByName("::1"));
        } catch (IOException e) {
            return; // no IPv6 on this machine
        }
        try (ServerSocket server = ss) {
            BlockingQueue<String> hosts = new LinkedBlockingQueue<>();
            daemon(() -> {
                Socket s = server.accept();
                String head = readHttpHead(s.getInputStream());
                for (String line : head.split("\r\n")) if (line.startsWith("Host:")) hosts.add(line);
                s.getOutputStream().write(switching(head, ""));
                Thread.sleep(500);
                s.close();
            });
            SimpleWebsocket c = SimpleWebsocket.connect(URI.create("ws://[::1]:" + server.getLocalPort() + "/"));
            assertEquals("Host: [::1]:" + server.getLocalPort(), hosts.poll(3, TimeUnit.SECONDS));
            c.close();
        }
    }

    @Test
    void defaultPorts() throws Exception {
        // Through a proxy, the CONNECT line shows which port the connector picked for a URI without one.
        BlockingQueue<String> connectLines = new LinkedBlockingQueue<>();
        try (ServerSocket proxy = fakeServer(head -> {
            connectLines.add(head.substring(0, head.indexOf("\r\n")));
            return "HTTP/1.1 502 Bad Gateway\r\n\r\n".getBytes();
        })) {
            WebSocketConnector viaProxy = new WebSocketConnector()
                    .setProxy(new Proxy(Proxy.Type.HTTP, new InetSocketAddress("127.0.0.1", proxy.getLocalPort())));
            assertThrows(IOException.class, () -> viaProxy.connect(URI.create("ws://example.com/")));
            assertEquals("CONNECT example.com:80 HTTP/1.1", connectLines.poll(3, TimeUnit.SECONDS));
            assertThrows(IOException.class, () -> viaProxy.connect(URI.create("wss://example.com/")));
            assertEquals("CONNECT example.com:443 HTTP/1.1", connectLines.poll(3, TimeUnit.SECONDS));
        }
    }

    @Test
    void redirectTargets() throws Exception {
        try (TestServer server = new TestServer()) {
            server.on("/invalid", req -> {
                req.response.setHeader("302 Found");
                req.response.setHeader("Location", "http://bad host/");
            }).on("/tohttps", req -> {
                req.response.setHeader("302 Found");
                req.response.setHeader("Location", "https://127.0.0.1/"); // same host, default port 443
            });
            WebSocketConnector follow = new WebSocketConnector().setMaxRedirects(2).setHandshakeTimeout(3000);
            IOException e = assertThrows(IOException.class, () -> follow.connect(server.uri("/invalid")));
            assertTrue(e.getMessage().startsWith("Invalid redirect location"), e.getMessage());
            // https://127.0.0.1/ is followed as wss://127.0.0.1:443/, where no WebSocket server listens
            e = assertThrows(IOException.class, () -> follow.connect(server.uri("/tohttps")));
            assertFalse(e.getMessage() != null && e.getMessage().startsWith("Unsupported redirect"), e.getMessage());
        }
    }
}
