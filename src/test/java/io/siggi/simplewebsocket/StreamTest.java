package io.siggi.simplewebsocket;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.Writer;
import java.net.Socket;
import java.util.Random;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.siggi.simplewebsocket.TestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Sending and receiving messages as streams.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class StreamTest {
    private static final String TEXT;

    static {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 20000; i++) sb.append("ab€😀").append(i); // multi-byte characters, about 300 KB
        TEXT = sb.toString();
    }

    @Test
    void textAndBinaryStreams() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket client = new SimpleWebsocket(p[0], true);
        SimpleWebsocket server = new SimpleWebsocket(p[1], false);
        // written in odd-sized pieces, so characters are split across fragments
        try (Writer w = client.sendTextStream()) {
            for (int i = 0; i < TEXT.length(); i += 777) w.write(TEXT, i, Math.min(777, TEXT.length() - i));
        }
        client.send(WebSocketMessage.create("after"));
        WebSocketInputStream in = server.readStream();
        assertTrue(in.isText());
        assertFalse(in.isBinary());
        assertEquals(WebSocketMessage.OPCODE_TEXT, in.getOpcode());
        assertEquals(TEXT, CompressionTest.readAll(in));
        assertEquals(-1, in.read(), "stays at the end");
        assertEquals("after", server.read().getText());

        try (Writer w = client.sendTextStream()) {
            w.write(TEXT);
        }
        assertEquals(TEXT, server.read().getText(), "a stream can be read whole with read()");

        byte[] bin = new byte[100000];
        new Random(5).nextBytes(bin);
        server.useNonBlockingMode(0);
        try (OutputStream o = server.sendBinaryStream()) {
            o.write(bin, 0, 1);
            for (int i = 1; i < 50000; i++) o.write(bin[i]);
            o.flush();
            o.flush(); // nothing new to flush
            o.write(bin, 50000, 50000);
        }
        WebSocketInputStream cin = client.readStream();
        assertTrue(cin.isBinary());
        ByteArrayOutputStream got = new ByteArrayOutputStream();
        int first = cin.read();
        got.write(first);
        byte[] buf = new byte[4096];
        int n;
        while ((n = cin.read(buf, 0, buf.length)) != -1) got.write(buf, 0, n);
        assertArrayEquals(bin, got.toByteArray());
        assertEquals(0, cin.read(buf, 0, 0));
        assertThrows(IndexOutOfBoundsException.class, () -> cin.read(buf, -1, 1));

        server.sendBinaryStream().close();
        assertEquals(0, client.read().getLength(), "an empty stream is an empty message");
        client.close();
    }

    @Test
    void streamWritesAfterCloseFail() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket client = new SimpleWebsocket(p[0], true);
        OutputStream o = client.sendBinaryStream();
        o.write(1);
        o.close();
        o.close(); // twice is fine
        assertThrows(IOException.class, () -> o.write(1));
        assertThrows(IOException.class, () -> o.write(new byte[1], 0, 1));
        assertThrows(IOException.class, o::flush);
        assertThrows(IndexOutOfBoundsException.class, () -> client.sendBinaryStream().write(new byte[1], 2, 1));
        p[1].close();
    }

    @Test
    void streamFailsWhenTheConnectionCloses() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket client = new SimpleWebsocket(p[0], true);
        OutputStream o = client.sendBinaryStream();
        client.close();
        assertThrows(IOException.class, () -> {
            o.write(new byte[20000]);
            o.close();
        });
        // the stream released its hold, so other sends don't wait forever
        assertThrows(IOException.class, () -> client.send(WebSocketMessage.create("x")));
        p[1].close();
    }

    @Test
    void otherSendsWaitForAnOpenStream() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket client = new SimpleWebsocket(p[0], true);
        SimpleWebsocket server = new SimpleWebsocket(p[1], false);
        server.setHandleIncomingPingsAutomatically(false);
        OutputStream o = client.sendBinaryStream();
        o.write(new byte[20000]); // two fragments go out
        AtomicBoolean sent = new AtomicBoolean();
        Thread t = new Thread(() -> {
            try {
                client.send(WebSocketMessage.create("waiting"));
                sent.set(true);
            } catch (IOException ignored) {
            }
        });
        t.start();
        Thread.sleep(300);
        assertFalse(sent.get(), "send() waits while a stream is open");
        client.send(WebSocketMessage.create(WebSocketMessage.OPCODE_PING)); // control frames don't wait
        o.close();
        t.join(2000);
        assertTrue(sent.get());
        assertEquals(9, server.read().getOpcode(), "the ping arrives mid-stream");
        WebSocketMessage streamed = server.read();
        assertEquals(20000, streamed.getLength());
        assertEquals("waiting", server.read().getText());

        // an interrupted wait gives up
        OutputStream o2 = client.sendBinaryStream();
        Thread.currentThread().interrupt();
        assertThrows(java.io.InterruptedIOException.class, () -> client.send(WebSocketMessage.create("x")));
        assertTrue(Thread.interrupted());
        o2.close();
        client.close();
    }

    @Test
    void partlyReadStreamIsSkipped() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket client = new SimpleWebsocket(p[0], true);
        SimpleWebsocket server = new SimpleWebsocket(p[1], false);
        for (int i = 0; i < 2; i++) {
            try (Writer w = client.sendTextStream()) {
                w.write(TEXT);
            }
        }
        client.send(WebSocketMessage.create("next"));
        WebSocketInputStream partial = server.readStream();
        assertEquals(10, partial.read(new byte[10]));
        assertTrue(partial.available() > 0);
        partial.close();
        assertEquals(0, partial.available());
        assertThrows(IOException.class, partial::read, "closed");
        WebSocketInputStream second = server.readStream();
        assertEquals(1, second.read(new byte[1]), "the next readStream skipped the rest of the first");
        assertEquals("next", server.read().getText(), "and read() skips the rest of the second");
        client.close();
    }

    @Test
    void controlFramesDuringStreams() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket server = new SimpleWebsocket(p[1], false);
        // while waiting for a message: a ping (answered) and a pong (ignored)
        send(p[0], clientFrame(0x89, "a".getBytes()), clientFrame(0x8A, new byte[0]), clientFrame(0x01, "he".getBytes()));
        WebSocketInputStream in = server.readStream();
        // in the middle of the message: the same
        send(p[0], clientFrame(0x89, "b".getBytes()), clientFrame(0x8A, new byte[0]), clientFrame(0x80, "llo".getBytes()));
        assertEquals("hello", CompressionTest.readAll(in));
        p[0].setSoTimeout(3000);
        assertEquals("a", readFrame(p[0].getInputStream()).text());
        assertEquals("b", readFrame(p[0].getInputStream()).text());

        // a close frame while waiting: null
        send(p[0], clientFrame(0x88, new byte[0]));
        assertNull(server.readStream());
        assertNull(server.readStream());
        p[0].close();
    }

    @Test
    void connectionEndsMidStream() throws Exception {
        for (boolean closeFrame : new boolean[]{true, false}) {
            Socket[] p = socketPair();
            SimpleWebsocket server = new SimpleWebsocket(p[1], false);
            send(p[0], clientFrame(0x01, "par".getBytes()));
            WebSocketInputStream in = server.readStream();
            assertEquals('p', in.read());
            in.read(new byte[2]);
            if (closeFrame) send(p[0], clientFrame(0x88, new byte[0]));
            else p[0].shutdownOutput();
            IOException e = assertThrows(IOException.class, in::read);
            assertEquals("WebSocket closed before the end of the message", e.getMessage());
            assertThrows(IOException.class, in::read, "receivedCloseFrame / closed: still fails");
            p[0].close();
        }
        // the peer disconnects before a message starts
        Socket[] p = socketPair();
        SimpleWebsocket server = new SimpleWebsocket(p[1], false);
        p[0].close();
        assertNull(server.readStream());
    }

    @Test
    void invalidContentMidStream() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket server = new SimpleWebsocket(p[1], false);
        send(p[0], clientFrame(0x01, "hello ".getBytes()));
        WebSocketInputStream bad = server.readStream();
        send(p[0], clientFrame(0x00, new byte[]{(byte) 0xff, 'x'}));
        assertThrows(IOException.class, () -> CompressionTest.readAll(bad));
        p[0].setSoTimeout(3000);
        assertEquals(1007, readFrame(p[0].getInputStream()).closeCode(), "fails right away");
        p[0].close();

        // a protocol error before the message starts
        p = socketPair();
        server = new SimpleWebsocket(p[1], false);
        send(p[0], frame(0x81, false, "x".getBytes()));
        assertNull(server.readStream());
        p[0].close();

        // a frame that can't start a message
        p = socketPair();
        server = new SimpleWebsocket(p[1], false);
        send(p[0], clientFrame(0x80, "x".getBytes()));
        assertNull(server.readStream());
        p[0].close();
    }

    @Test
    void readStreamTimeoutIsRecordedAndThrown() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket server = new SimpleWebsocket(p[1], false);
        server.setPingInterval(0);
        server.setReadTimeout(300);
        assertThrows(java.net.SocketTimeoutException.class, server::readStream);
        server.close();
        assertTrue(server.getCloseInfo().getError() instanceof java.net.SocketTimeoutException);
        // once closing, a failing read returns null instead
        SimpleWebsocket closing = new SimpleWebsocket(socketPair()[1], false);
        closing.setPingInterval(0);
        closing.setReadTimeout(0);
        BlockingQueue<Object> result = new java.util.concurrent.LinkedBlockingQueue<>();
        new Thread(() -> {
            try {
                result.add(String.valueOf(closing.readStream()));
            } catch (Exception e) {
                result.add(e);
            }
        }).start();
        Thread.sleep(200);
        closing.close();
        assertEquals("null", result.poll(10, java.util.concurrent.TimeUnit.SECONDS));
        p[0].close();
    }

    @Test
    void binaryStreamIsNotText() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket server = new SimpleWebsocket(p[1], false);
        send(p[0], clientFrame(0x82, new byte[]{1}));
        WebSocketInputStream in = server.readStream();
        assertFalse(in.isText());
        assertEquals(WebSocketMessage.OPCODE_BINARY, in.getOpcode());
        OutputStream o = new SimpleWebsocket(p[0], true).sendBinaryStream();
        assertThrows(IndexOutOfBoundsException.class, () -> o.write(new byte[1], -1, 1));
        assertThrows(IndexOutOfBoundsException.class, () -> o.write(new byte[1], 0, -1));
        p[0].close();
    }
}
