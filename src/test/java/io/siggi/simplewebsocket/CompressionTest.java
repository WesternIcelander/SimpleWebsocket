package io.siggi.simplewebsocket;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.zip.Deflater;
import java.util.zip.Inflater;

import static io.siggi.simplewebsocket.TestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * permessage-deflate over real connections.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class CompressionTest {
    private static final String BIG = repeat("hello compression ", 5000);

    private static String inflate(byte[] payload) throws Exception {
        Inflater inflater = new Inflater(true);
        inflater.setInput(concat(payload, new byte[]{0, 0, (byte) 0xff, (byte) 0xff}));
        byte[] out = new byte[1 << 20];
        return new String(out, 0, inflater.inflate(out), StandardCharsets.UTF_8);
    }

    private static byte[] deflate(String text) {
        byte[] input = text.getBytes(StandardCharsets.UTF_8);
        Deflater deflater = new Deflater(6, true);
        deflater.setInput(input);
        byte[] out = new byte[input.length + 64];
        int n = deflater.deflate(out, 0, out.length, Deflater.SYNC_FLUSH);
        return Arrays.copyOf(out, n - 4);
    }

    @Test
    void libraryToLibrary() throws Exception {
        BlockingQueue<SimpleWebsocket> accepted = new LinkedBlockingQueue<>();
        WebSocketAcceptor compressing = new WebSocketAcceptor().setCompressOutgoing(true).setMaxPayloadLength(1 << 20);
        try (TestServer server = new TestServer()) {
            server.on("/", req -> {
                SimpleWebsocket ws = compressing.accept(req);
                accepted.add(ws);
                WebSocketMessage m;
                while ((m = ws.read()) != null) {
                    if (m.isText()) ws.send(WebSocketMessage.create(m.getText()));
                    else if (m.isBinary()) ws.send(WebSocketMessage.create(m.getBytes()));
                }
            });
            SimpleWebsocket c = new WebSocketConnector().setCompressOutgoing(true).setMaxPayloadLength(1 << 20).connect(server.uri("/"));
            SimpleWebsocket s = accepted.poll(3, TimeUnit.SECONDS);
            assertTrue(c.isCompressionNegotiated() && s.isCompressionNegotiated());
            assertTrue(c.isCompressingOutgoing() && s.isCompressingOutgoing());
            for (String msg : new String[]{"", "x", "", "hi there", BIG, "", BIG, "after big"}) {
                c.send(WebSocketMessage.create(msg));
                assertEquals(msg, c.read().getText(), "length " + msg.length());
            }
            byte[] random = new byte[200000];
            new Random(1).nextBytes(random);
            c.send(WebSocketMessage.create(random));
            assertArrayEquals(random, c.read().getBytes());
            c.setCompressOutgoing(false);
            assertFalse(c.isCompressingOutgoing());
            c.send(WebSocketMessage.create(BIG));
            assertEquals(BIG, c.read().getText(), "turned off mid-connection");
            c.close();
        }
    }

    @Test
    void defaultsAndDisabling() throws Exception {
        BlockingQueue<SimpleWebsocket> accepted = new LinkedBlockingQueue<>();
        WebSocketAcceptor off = new WebSocketAcceptor().setAllowIncomingCompression(false);
        try (TestServer server = new TestServer()) {
            server.on("/default", req -> {
                SimpleWebsocket ws = SimpleWebsocket.accept(req);
                accepted.add(ws);
                while (ws.read() != null) {
                }
            }).on("/off", req -> {
                SimpleWebsocket ws = off.accept(req);
                accepted.add(ws);
                WebSocketMessage m;
                while ((m = ws.read()) != null) if (m.isText()) ws.send(m);
            });
            SimpleWebsocket c = SimpleWebsocket.connect(server.uri("/default"));
            SimpleWebsocket s = accepted.poll(3, TimeUnit.SECONDS);
            assertTrue(c.isCompressionNegotiated(), "negotiated by default");
            assertFalse(c.isCompressingOutgoing(), "but outgoing compression is off");
            assertFalse(s.isCompressingOutgoing());
            c.close();

            c = new WebSocketConnector().setCompressOutgoing(true).connect(server.uri("/off"));
            accepted.poll(3, TimeUnit.SECONDS);
            assertFalse(c.isCompressionNegotiated());
            c.send(WebSocketMessage.create("plain"));
            assertEquals("plain", c.read().getText());
            c.close();

            try (RawConnection r = rawConnect(server.port(), "/off", "Sec-WebSocket-Extensions: permessage-deflate\r\n")) {
                assertFalse(r.response.toLowerCase().contains("sec-websocket-extensions"));
            }
        }
    }

    @Test
    void wireFormatAndWindowBits() throws Exception {
        WebSocketAcceptor compressing = new WebSocketAcceptor().setCompressOutgoing(true);
        try (TestServer server = new TestServer()) {
            server.on("/", echo(compressing));
            try (RawConnection r = rawConnect(server.port(), "/",
                    "Sec-WebSocket-Extensions: permessage-deflate; server_max_window_bits=9; server_no_context_takeover\r\n")) {
                assertTrue(r.response.contains("permessage-deflate; server_no_context_takeover; server_max_window_bits=9"));
                String small = repeat("abcdefghijklmnopqrstuvwxy", 20); // 500 bytes, fits a 512 byte window
                r.send(clientFrame(0x81, small.getBytes()));
                Frame f = r.readFrame();
                assertTrue(f.rsv1(), "compressed");
                assertEquals("echo:" + small, inflate(f.payload));
                r.send(clientFrame(0x81, (small + small).getBytes()));
                f = r.readFrame();
                assertFalse(f.rsv1(), "too big for the window, sent uncompressed");
                r.send(clientFrame(0xC1, deflate(small)));
                f = r.readFrame();
                assertEquals("echo:" + small, inflate(f.payload), "compressed input is decompressed");
            }
        }
    }

    @Test
    void invalidCompressedInput() throws Exception {
        try (TestServer server = new TestServer()) {
            server.on("/", echo(new WebSocketAcceptor()));
            // a compression bomb: 4 KB that would inflate to 4 MiB, against the default 1 MiB message limit
            ByteArrayOutputStream bomb = new ByteArrayOutputStream();
            Deflater d = new Deflater(9, true);
            d.setInput(new byte[4 << 20]); // compresses to about 4 KB, so it fits in one 16 KiB frame
            d.finish();
            byte[] buf = new byte[65536];
            while (!d.finished()) bomb.write(buf, 0, d.deflate(buf));
            try (RawConnection r = rawConnect(server.port(), "/", "Sec-WebSocket-Extensions: permessage-deflate\r\n")) {
                assertTrue(bomb.size() < 16384, "the frame itself is within the frame limit");
                r.send(clientFrame(0xC2, bomb.toByteArray()));
                Frame close = r.readFrame();
                assertEquals(1009, close.closeCode());
                assertEquals("Message too big", close.closeReason(), "stopped by the limit on the decompressed size");
            }
            try (RawConnection r = rawConnect(server.port(), "/", "Sec-WebSocket-Extensions: permessage-deflate\r\n")) {
                r.send(clientFrame(0xC2, new byte[]{(byte) 0xff, (byte) 0xff, 0x12}));
                assertEquals(1007, r.readFrame().closeCode(), "corrupt deflate data");
            }
            try (RawConnection r = rawConnect(server.port())) {
                r.send(clientFrame(0xC1, deflate("hi")));
                assertEquals(1002, r.readFrame().closeCode(), "RSV1 without negotiation");
            }
            try (RawConnection r = rawConnect(server.port(), "/", "Sec-WebSocket-Extensions: permessage-deflate\r\n")) {
                r.send(clientFrame(0x41, deflate("hi")), clientFrame(0xC0, new byte[0]));
                assertEquals(1002, r.readFrame().closeCode(), "RSV1 on a continuation frame");
            }
            try (RawConnection r = rawConnect(server.port(), "/", "Sec-WebSocket-Extensions: permessage-deflate\r\n")) {
                byte[] compressed = deflate("hello fragmented");
                r.send(clientFrame(0x41, Arrays.copyOf(compressed, 4)),
                        clientFrame(0x80, Arrays.copyOfRange(compressed, 4, compressed.length)));
                assertEquals("echo:hello fragmented", r.readFrame().text(), "a compressed message in fragments");
            }
        }
    }

    @Test
    void compressedStreams() throws Exception {
        BlockingQueue<SimpleWebsocket> accepted = new LinkedBlockingQueue<>();
        try (TestServer server = new TestServer()) {
            server.on("/", req -> accepted.add(new WebSocketAcceptor().setCompressOutgoing(true).accept(req)));
            SimpleWebsocket c = new WebSocketConnector().setCompressOutgoing(true).connect(server.uri("/"));
            SimpleWebsocket s = accepted.poll(3, TimeUnit.SECONDS);
            try (java.io.OutputStream out = c.sendBinaryStream()) {
                out.write("hello hello hello".getBytes());
                out.flush(); // a flushed fragment followed by an empty final fragment
            }
            c.send(WebSocketMessage.create("after the stream"));
            assertEquals("hello hello hello", new String(s.read().getBytes(), StandardCharsets.UTF_8));
            assertEquals("after the stream", s.read().getText());
            try (java.io.Writer w = c.sendTextStream()) {
                w.write(BIG);
            }
            assertEquals(BIG, readAll(s.readStream()));
            c.close();
        }
    }

    static String readAll(java.io.InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[3000];
        int n;
        while ((n = in.read(buf)) != -1) out.write(buf, 0, n);
        return new String(out.toByteArray(), StandardCharsets.UTF_8);
    }
}
