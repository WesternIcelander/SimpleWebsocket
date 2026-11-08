package io.siggi.simplewebsocket;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static io.siggi.simplewebsocket.TestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Write timeouts, the send queue, and pings.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class SendAndPingTest {

    @Test
    void writeTimeoutFreesABlockedSender() throws IOException {
        Socket[] p = socketPair(); // p[0] never reads
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        ws.setWriteTimeout(1000);
        assertEquals(1000, ws.getWriteTimeout());
        long t0 = System.currentTimeMillis();
        assertThrows(IOException.class, () -> {
            while (true) ws.send(WebSocketMessage.create(new byte[60000]));
        });
        assertTrue(System.currentTimeMillis() - t0 < 5000);
        assertThrows(IOException.class, () -> ws.send(WebSocketMessage.create("x")));
        assertTrue(ws.getCloseInfo().getError() instanceof SocketTimeoutException);
        p[0].close();
    }

    @Test
    void fullSendQueueClosesTheConnection() throws IOException {
        Socket[] p = socketPair(); // p[0] never reads
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        ws.setMaxQueuedBytes(4 * 1024 * 1024);
        assertEquals(4 * 1024 * 1024, ws.getMaxQueuedBytes());
        ws.useNonBlockingMode(0);
        long sent = 0;
        try {
            while (true) {
                ws.send(WebSocketMessage.create(new byte[60000]));
                sent += 60000;
            }
        } catch (IOException e) {
            assertEquals("Send queue full, closed the WebSocket", e.getMessage());
        }
        assertTrue(sent < 64L * 1024 * 1024);
        assertFalse(ws.isOpen());
        assertTrue(ws.getCloseInfo().getError().getMessage().contains("Send queue full"));
        p[0].close();
    }

    @Test
    void queueSizeIsVisible() throws Exception {
        Socket[] p = socketPair();
        p[0].setReceiveBufferSize(4096);
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        assertEquals(0, ws.getQueuedBytes());
        assertEquals(0, ws.getQueuedMessageCount());
        ws.setWriteTimeout(0);
        ws.useNonBlockingMode(0);
        for (int i = 0; i < 200; i++) ws.send(WebSocketMessage.create(new byte[10000]));
        Thread.sleep(500);
        long queued = ws.getQueuedBytes();
        assertTrue(queued > 500000, "queued " + queued);
        assertEquals(queued, ws.getQueuedMessageCount() * 10000L);
        InputStream in = p[0].getInputStream();
        byte[] buf = new byte[65536];
        long total = 0;
        while (total < 200L * 10004) total += in.read(buf);
        Thread.sleep(200);
        assertEquals(0, ws.getQueuedBytes());
        assertEquals(0, ws.getQueuedMessageCount());
        p[0].close();
    }

    @Test
    void pingsAreAnsweredAutomaticallyOrReturned() throws IOException {
        for (boolean automatic : new boolean[]{true, false}) {
            Socket[] p = socketPair();
            SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
            ws.setHandleIncomingPingsAutomatically(automatic);
            assertEquals(automatic, ws.isHandlingIncomingPingsAutomatically());
            send(p[0], clientFrame(0x89, "hey".getBytes()), clientFrame(0x81, "hi".getBytes()));
            WebSocketMessage first = ws.read();
            p[0].setSoTimeout(500);
            if (automatic) {
                assertEquals("hi", first.getText(), "the ping isn't returned");
                Frame pong = readFrame(p[0].getInputStream());
                assertEquals(10, pong.opcode());
                assertEquals("hey", pong.text());
            } else {
                assertEquals(9, first.getOpcode(), "the ping is returned");
                assertEquals("hi", ws.read().getText());
                assertThrows(SocketTimeoutException.class, () -> readFrame(p[0].getInputStream()), "no pong sent");
            }
            p[0].close();
        }
    }

    @Test
    void nonBlockingModeAnswersPingsAndDeliversPongs() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        BlockingQueue<Integer> received = new LinkedBlockingQueue<>();
        ws.addListener((s, m) -> received.add(m.getOpcode()));
        AtomicInteger threads = new AtomicInteger();
        ws.useNonBlockingMode(100, true, r -> {
            threads.incrementAndGet();
            Thread t = new Thread(r);
            t.setDaemon(true);
            return t;
        });
        assertEquals(2, threads.get(), "the thread factory is used");
        assertEquals(100, ws.getPingInterval());
        p[0].setSoTimeout(3000);
        Frame ping = readFrame(p[0].getInputStream());
        assertEquals(9, ping.opcode(), "pings sent at the interval");
        send(p[0], clientFrame(0x8A, new byte[0]), clientFrame(0x89, "q".getBytes()));
        assertEquals(10, (int) received.poll(3, TimeUnit.SECONDS), "pongs go to listeners");
        Frame f;
        do {
            f = readFrame(p[0].getInputStream());
        } while (f.opcode() == 9);
        assertEquals(10, f.opcode());
        assertEquals("q", f.text());
        assertNull(received.poll(200, TimeUnit.MILLISECONDS), "the ping isn't delivered");
        p[0].close();
    }

    @Test
    void nonBlockingModeWithPingIntervalSetting() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        ws.setPingInterval(150);
        ws.useNonBlockingMode();
        p[0].setSoTimeout(3000);
        assertEquals(9, readFrame(p[0].getInputStream()).opcode());
        p[0].close();
    }

    @Test
    void keepalivePingsWhileReading() throws Exception {
        for (boolean tls : new boolean[]{false, true}) {
            Socket[] pair = tls ? tlsSocketPair() : socketPair();
            SimpleWebsocket server = new SimpleWebsocket(pair[1], false);
            SimpleWebsocket client = new SimpleWebsocket(pair[0], true);
            server.setPingInterval(200);
            server.setReadTimeout(1000);
            assertEquals(1000, server.getReadTimeout());
            AtomicInteger pings = new AtomicInteger();
            client.setHandleIncomingPingsAutomatically(false);
            client.addListener((s, m) -> {
                if (m.getOpcode() == WebSocketMessage.OPCODE_PING) {
                    pings.incrementAndGet();
                    try {
                        s.send(WebSocketMessage.createPong(m));
                    } catch (IOException ignored) {
                    }
                }
            });
            client.useNonBlockingMode(0);
            new Thread(() -> {
                try {
                    Thread.sleep(2500);
                    client.send(WebSocketMessage.create("late"));
                    client.send(WebSocketMessage.create(repeat("z", 50000)));
                } catch (Exception ignored) {
                }
            }).start();
            WebSocketMessage m = server.read();
            assertEquals("late", m.getText(), "no timeout while the peer answers pings, and their pongs aren't returned");
            assertTrue(pings.get() >= 8, pings.get() + " pings");
            server.setMaxPayloadLength(1 << 20);
            assertEquals(50000, server.read().getLength(), "frames are read intact after the timed waits");
            client.close();
        }
    }

    @Test
    void deadPeerTimesOut() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket server = new SimpleWebsocket(p[1], false);
        server.setPingInterval(200);
        server.setReadTimeout(1000);
        long t0 = System.currentTimeMillis();
        assertThrows(SocketTimeoutException.class, server::read);
        long took = System.currentTimeMillis() - t0;
        assertTrue(took >= 950 && took < 2000, took + "ms");
        p[0].setSoTimeout(500);
        int pings = 0;
        try {
            while (readFrame(p[0].getInputStream()).opcode() == 9) pings++;
        } catch (SocketTimeoutException ignored) {
        }
        assertTrue(pings >= 4, pings + " pings");
        server.close();
        assertTrue(server.getCloseInfo().getError() instanceof SocketTimeoutException);
        p[0].close();
    }

    @Test
    void noPingsWhenDisabled() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket server = new SimpleWebsocket(p[1], false);
        server.setPingInterval(0);
        server.setReadTimeout(500);
        assertThrows(SocketTimeoutException.class, server::read);
        p[0].setSoTimeout(200);
        assertThrows(SocketTimeoutException.class, () -> p[0].getInputStream().read());
        assertThrows(IllegalArgumentException.class, () -> server.setPingInterval(-1));
        assertThrows(IllegalArgumentException.class, () -> server.setReadTimeout(-1));
        assertThrows(IllegalArgumentException.class, () -> server.setWriteTimeout(-1));
        assertThrows(IllegalArgumentException.class, () -> server.setMaxQueuedBytes(-1));
        assertThrows(IllegalArgumentException.class, () -> server.setMaxMessageSize(-1));
        assertThrows(IllegalArgumentException.class, () -> server.setMaxPayloadLength(-1));
        p[0].close();
    }

    @Test
    void pingsWithoutReadTimeout() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket server = new SimpleWebsocket(p[1], false);
        server.setPingInterval(100);
        server.setReadTimeout(0);
        new Thread(() -> {
            try {
                Thread.sleep(700);
                send(p[0], clientFrame(0x81, "late".getBytes()));
            } catch (Exception ignored) {
            }
        }).start();
        assertEquals("late", server.read().getText());
        p[0].setSoTimeout(1000);
        assertEquals(9, readFrame(p[0].getInputStream()).opcode(), "pinged while waiting");
        p[0].close();
    }
}
