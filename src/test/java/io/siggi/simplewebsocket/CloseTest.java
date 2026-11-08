package io.siggi.simplewebsocket;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.EOFException;
import java.io.IOException;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static io.siggi.simplewebsocket.TestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * The closing handshake, close codes and reasons, and close info.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class CloseTest {

    @Test
    void closeDoesNotHangWhenThePeerStopsReading() throws Exception {
        for (boolean nonBlocking : new boolean[]{false, true}) {
            Socket[] p = socketPair(); // p[0] never reads
            SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
            ws.setWriteTimeout(0); // only the close timeout may free the stuck sender
            if (nonBlocking) ws.useNonBlockingMode(0);
            AtomicReference<Throwable> senderEnd = new AtomicReference<>();
            Thread sender = new Thread(() -> {
                try {
                    for (int i = 0; nonBlocking ? i < 200 : true; i++) ws.send(WebSocketMessage.create(new byte[60000]));
                } catch (Throwable t) {
                    senderEnd.set(t);
                }
            });
            sender.start();
            Thread.sleep(1000); // let the buffers fill up
            long t0 = System.currentTimeMillis();
            ws.close();
            long took = System.currentTimeMillis() - t0;
            assertTrue(took < 7000, "close() took " + took + "ms");
            if (nonBlocking) {
                Thread.sleep(5500);
                assertTrue(p[1].isClosed(), "socket force-closed after the close timeout");
            } else {
                sender.join(8000);
                assertFalse(sender.isAlive(), "stuck sender released");
                assertTrue(senderEnd.get() instanceof IOException);
            }
            p[0].close();
        }
    }

    @Test
    void nonBlockingCloseSendsQueuedMessagesFirst() throws IOException {
        Socket[] p = socketPair();
        SimpleWebsocket server = new SimpleWebsocket(p[1], false);
        SimpleWebsocket client = new SimpleWebsocket(p[0], true);
        server.useNonBlockingMode(0);
        for (int i = 0; i < 3; i++) server.send(WebSocketMessage.create("m" + i));
        server.close();
        assertThrows(IOException.class, () -> server.send(WebSocketMessage.create("too late")));
        server.send(WebSocketMessage.create(WebSocketMessage.OPCODE_CLOSE)); // a second close is ignored
        StringBuilder got = new StringBuilder();
        WebSocketMessage m;
        while ((m = client.read()) != null) got.append(m.getOpcode() == 8 ? "CLOSE" : m.getText() + " ");
        assertEquals("m0 m1 m2 CLOSE", got.toString());
    }

    @Test
    void closeFromInterruptedThreadStillSendsCloseFrame() throws IOException {
        Socket[] p = socketPair();
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        Thread.currentThread().interrupt();
        ws.close();
        assertTrue(Thread.interrupted(), "interrupt status restored");
        p[0].setSoTimeout(3000);
        assertEquals(8, readFrame(p[0].getInputStream()).opcode());
        p[0].close();
    }

    @Test
    void sendAfterCloseThrows() throws IOException {
        Socket[] p = socketPair();
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        ws.close();
        ws.close(); // twice is fine
        IOException e = assertThrows(IOException.class, () -> ws.send(WebSocketMessage.create("x")));
        assertEquals("WebSocket is closed", e.getMessage());
        ws.send(WebSocketMessage.create(WebSocketMessage.OPCODE_CLOSE)); // closing again is ignored
        assertThrows(IOException.class, ws::sendBinaryStream);
        p[0].close();
    }

    @Test
    void closeWithCodeAndReason() throws Exception {
        try (TestServer server = new TestServer()) {
            BlockingQueue<WebSocketMessage> serverSaw = new LinkedBlockingQueue<>();
            server.on("/blocking", req -> {
                SimpleWebsocket ws = SimpleWebsocket.accept(req);
                ws.close(4001, "bye now ünicode");
                while (ws.read() != null) {
                }
            }).on("/nonblocking", req -> {
                SimpleWebsocket ws = SimpleWebsocket.accept(req);
                ws.useNonBlockingMode(0);
                ws.send(WebSocketMessage.create("first"));
                ws.close(SimpleWebsocket.CLOSE_GOING_AWAY, "restart");
            }).on("/record", req -> {
                SimpleWebsocket ws = SimpleWebsocket.accept(req);
                WebSocketMessage m;
                while ((m = ws.read()) != null) serverSaw.add(m);
            });

            SimpleWebsocket c = SimpleWebsocket.connect(server.uri("/blocking"));
            WebSocketMessage r = c.read();
            assertEquals(4001, r.getCloseStatusCode());
            assertEquals("bye now ünicode", r.getCloseReason());
            assertNull(c.read());

            c = SimpleWebsocket.connect(server.uri("/nonblocking"));
            assertEquals("first", c.read().getText());
            r = c.read();
            assertEquals(1001, r.getCloseStatusCode());
            assertEquals("restart", r.getCloseReason());

            c = SimpleWebsocket.connect(server.uri("/record"));
            c.close(SimpleWebsocket.CLOSE_NORMAL);
            assertEquals(1000, serverSaw.poll(3, TimeUnit.SECONDS).getCloseStatusCode());
            assertEquals(1000, c.read().getCloseStatusCode(), "echoed");

            SimpleWebsocket c2 = SimpleWebsocket.connect(server.uri("/record"));
            for (int bad : new int[]{999, 1004, 1005, 1006, 1015, 2000, 5000}) {
                assertThrows(IllegalArgumentException.class, () -> c2.close(bad, null), "code " + bad);
            }
            assertThrows(IllegalArgumentException.class, () -> c2.close(1000, repeat("x", 124)));
            c2.close(1000, repeat("x", 123));
            assertEquals(123, serverSaw.poll(3, TimeUnit.SECONDS).getCloseReason().length());

            c = SimpleWebsocket.connect(server.uri("/record"));
            c.close();
            assertEquals(1005, serverSaw.poll(3, TimeUnit.SECONDS).getCloseStatusCode());
        }
    }

    @Test
    void nonBlockingFailureDeliversCloseFrame() throws Exception {
        // The peer's first frame arrives together with the handshake and is invalid, or a close frame. The close
        // frame in response must not be lost (the outgoing thread has to be running before the incoming one).
        try (TestServer server = new TestServer()) {
            server.on("/", req -> SimpleWebsocket.accept(req).useNonBlockingMode(0));
            byte[] invalidUtf8 = clientFrame(0x81, new byte[]{(byte) 0xf7, (byte) 0xbf, (byte) 0xbf, (byte) 0xbf});
            byte[] close1001 = clientFrame(0x88, new byte[]{0x03, (byte) 0xe9});
            for (int i = 0; i < 40; i++) {
                try (RawConnection r = rawConnect(server.port(), "/", null, invalidUtf8)) {
                    assertEquals(1007, r.readFrame().closeCode(), "attempt " + i);
                }
                try (RawConnection r = rawConnect(server.port(), "/", null, close1001)) {
                    assertEquals(1001, r.readFrame().closeCode(), "attempt " + i);
                }
            }
        }
    }

    @Test
    void messageTooBigCloseFrameIsDelivered() throws Exception {
        // The client sends a frame header that is over the limit; the 1009 must arrive rather than a TCP reset.
        try (TestServer server = new TestServer()) {
            server.on("/nonblocking", req -> SimpleWebsocket.accept(req).useNonBlockingMode(0));
            server.on("/blocking", req -> {
                SimpleWebsocket ws = SimpleWebsocket.accept(req);
                while (ws.read() != null) {
                }
            });
            byte[] header = {(byte) 0x82, (byte) (0x80 | 126), 0x4E, 0x20, 1, 2, 3, 4}; // 20000 bytes announced
            for (String path : new String[]{"/blocking", "/nonblocking"}) {
                for (int i = 0; i < 20; i++) {
                    try (RawConnection r = rawConnect(server.port(), path, null, concat(header, new byte[20000]))) {
                        assertEquals(1009, r.readFrame().closeCode(), path + " attempt " + i);
                    }
                }
            }
        }
    }

    @Test
    void cleanCloseDeliversEverythingWithoutReset() throws Exception {
        // The server sends a large message and closes while unread input from the client is pending.
        try (TestServer server = new TestServer()) {
            server.on("/", req -> {
                SimpleWebsocket ws = SimpleWebsocket.accept(req);
                new Thread(() -> {
                    try {
                        Thread.sleep(300);
                        ws.setMaxPayloadLength(1 << 20);
                        ws.send(WebSocketMessage.create(new byte[200000]));
                        ws.close();
                        while (ws.read() != null) {
                        }
                    } catch (Exception ignored) {
                    }
                }).start();
            });
            for (int i = 0; i < 5; i++) {
                try (RawConnection r = rawConnect(server.port())) {
                    for (int k = 0; k < 10; k++) r.send(clientFrame(0x81, new byte[]{'a'}));
                    Frame big = r.readFrame();
                    assertEquals(200000, big.payload.length);
                    assertEquals(8, r.readFrame().opcode());
                    r.send(clientFrame(0x88, new byte[0]));
                    assertEquals(-1, r.socket.getInputStream().read(), "then a clean end of stream");
                }
            }
        }
    }

    @Test
    void closeInfo() throws Exception {
        BlockingQueue<WebSocketCloseInfo> infos = new LinkedBlockingQueue<>();
        AtomicReference<String> mode = new AtomicReference<>("listener");
        try (TestServer server = new TestServer()) {
            server.on("/", req -> {
                SimpleWebsocket ws = SimpleWebsocket.accept(req);
                if (mode.get().equals("timeout")) {
                    ws.setPingInterval(0);
                    ws.setReadTimeout(300);
                    try {
                        ws.read();
                    } catch (SocketTimeoutException e) {
                        ws.close();
                    }
                    infos.add(ws.getCloseInfo());
                    return;
                }
                ws.addListener((s, m) -> {
                }); // only receivedMessage needs implementing
                ws.addListener(new WebSocketListener() {
                    @Override
                    public void receivedMessage(SimpleWebsocket s, WebSocketMessage m) {
                    }

                    @Override
                    public void socketClosed(SimpleWebsocket s, WebSocketCloseInfo info) {
                        infos.add(info);
                    }
                });
                ws.useNonBlockingMode(0);
            });

            SimpleWebsocket c = SimpleWebsocket.connect(server.uri("/"));
            assertNull(c.getCloseInfo(), "no close info while open");
            c.close(4000, "bye");
            while (c.read() != null) {
            }
            WebSocketCloseInfo ci = c.getCloseInfo();
            WebSocketCloseInfo si = infos.poll(5, TimeUnit.SECONDS);
            assertTrue(ci.isClean());
            assertEquals(4000, ci.getLocalStatusCode());
            assertEquals("bye", ci.getLocalReason());
            assertEquals(4000, ci.getRemoteStatusCode());
            assertFalse(ci.isInitiatedByPeer());
            assertNull(ci.getError());
            assertTrue(si.isClean());
            assertEquals(4000, si.getRemoteStatusCode());
            assertEquals("bye", si.getRemoteReason());
            assertTrue(si.isInitiatedByPeer());

            try (RawConnection r = rawConnect(server.port())) {
                r.send(frame(0x81, false, new byte[]{'h', 'i'})); // unmasked
                assertEquals(1002, r.readFrame().closeCode());
            }
            si = infos.poll(5, TimeUnit.SECONDS);
            assertEquals(1002, si.getLocalStatusCode());
            assertEquals("Unmasked frame from client", si.getLocalReason());
            assertFalse(si.isClean());
            assertTrue(si.getError().getMessage().contains("Unmasked"));
            assertEquals(WebSocketCloseInfo.NO_CLOSE_FRAME, si.getRemoteStatusCode());

            RawConnection dropped = rawConnect(server.port());
            Thread.sleep(200);
            dropped.close();
            si = infos.poll(5, TimeUnit.SECONDS);
            assertTrue(si.getError() instanceof EOFException, String.valueOf(si.getError()));
            assertFalse(si.isClean());

            mode.set("timeout");
            try (RawConnection r = rawConnect(server.port())) {
                si = infos.poll(5, TimeUnit.SECONDS);
                assertTrue(si.getError() instanceof SocketTimeoutException);
                assertEquals(WebSocketCloseInfo.NO_STATUS, si.getLocalStatusCode());
            }
        }
    }

    @Test
    void oldStyleListenerStillGetsSocketClosed() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        BlockingQueue<String> events = new LinkedBlockingQueue<>();
        ws.addListener(new WebSocketListener() {
            @Override
            public void receivedMessage(SimpleWebsocket socket, WebSocketMessage message) {
                events.add(message.getOpcode() == 8 ? "close frame" : "message " + message.getText());
            }

            @Override
            public void socketClosed(SimpleWebsocket socket) {
                events.add("closed");
            }
        });
        WebSocketListener removed = (s, m) -> events.add("removed listener called");
        ws.addListener(removed);
        ws.removeListener(removed);
        ws.useNonBlockingMode(0);
        ws.useNonBlockingMode(0); // a second call does nothing
        send(p[0], clientFrame(0x81, "x".getBytes()), clientFrame(0x88, new byte[0]));
        assertEquals("message x", events.poll(3, TimeUnit.SECONDS));
        assertEquals("close frame", events.poll(3, TimeUnit.SECONDS), "listeners receive the close frame too");
        assertEquals("closed", events.poll(3, TimeUnit.SECONDS));
        assertNull(events.poll(200, TimeUnit.MILLISECONDS));
        assertThrows(IllegalStateException.class, ws::read);
        assertThrows(IllegalStateException.class, ws::readStream);
        p[0].close();
    }

    @Test
    void peerDisconnectWithoutCloseFrame() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        p[0].close();
        assertNull(ws.read());
        assertFalse(ws.isOpen());
        assertTrue(ws.getCloseInfo().getError() instanceof EOFException);
    }

    @Test
    void readReturnsNullAfterLocalCloseCompletes() throws Exception {
        try (TestServer server = new TestServer()) {
            server.on("/", echo(new WebSocketAcceptor()));
            SimpleWebsocket c = SimpleWebsocket.connect(server.uri("/"));
            c.close();
            WebSocketMessage m = c.read();
            assertEquals(8, m.getOpcode());
            assertNull(c.read());
        }
    }

    private static java.util.concurrent.locks.ReentrantLock writeLock(SimpleWebsocket ws) throws Exception {
        java.lang.reflect.Field f = SimpleWebsocket.class.getDeclaredField("writeLock");
        f.setAccessible(true);
        return (java.util.concurrent.locks.ReentrantLock) f.get(ws);
    }

    @Test
    void closeGivesUpOnAWriteThatNeverFinishes() throws Exception {
        // Another thread holds the write lock (as if stuck writing) for longer than the 5 second close timeout.
        Socket[] p = socketPair();
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        java.util.concurrent.CountDownLatch locked = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.locks.ReentrantLock lock = writeLock(ws);
        Thread holder = new Thread(() -> {
            lock.lock();
            locked.countDown();
            try {
                Thread.sleep(7000);
            } catch (InterruptedException ignored) {
            } finally {
                lock.unlock();
            }
        });
        holder.start();
        locked.await();
        AtomicReference<Boolean> interruptKept = new AtomicReference<>();
        Thread closer = new Thread(() -> {
            try {
                ws.close();
            } catch (IOException ignored) {
            }
            interruptKept.set(Thread.currentThread().isInterrupted());
        });
        long t0 = System.currentTimeMillis();
        closer.start();
        Thread.sleep(500);
        closer.interrupt(); // waiting for the lock continues despite the interrupt
        closer.join(10000);
        long took = System.currentTimeMillis() - t0;
        assertTrue(took >= 4500 && took < 7000, "gave up after the close timeout: " + took + "ms");
        assertTrue(interruptKept.get(), "the interrupt status is restored");
        assertTrue(p[1].isClosed(), "the socket is closed instead");
        holder.interrupt();
        p[0].close();
    }

    private static Socket socketOf(SimpleWebsocket ws) throws Exception {
        java.lang.reflect.Field f = SimpleWebsocket.class.getDeclaredField("socket");
        f.setAccessible(true);
        return (Socket) f.get(ws);
    }

    @Test
    void closeWhenTheCloseFrameCantBeWritten() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        socketOf(ws).shutdownOutput();
        ws.close();
        assertTrue(p[1].isClosed(), "closed right away when the close frame can't be written");
        p[0].close();
    }

    @Test
    void readReturnsNullWhenTheSocketIsClosedDuringClose() throws Exception {
        // The peer never answers the close frame, so the socket is force-closed under a waiting read().
        Socket[] p = socketPair();
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        ws.setPingInterval(0);
        ws.setReadTimeout(0);
        BlockingQueue<Object> result = new LinkedBlockingQueue<>();
        new Thread(() -> {
            try {
                result.add(String.valueOf(ws.read()));
            } catch (Exception e) {
                result.add(e);
            }
        }).start();
        Thread.sleep(200);
        ws.close();
        assertEquals("null", result.poll(10, TimeUnit.SECONDS));
        p[0].close();
    }

    @Test
    void closeFrameSentThroughSendInNonBlockingMode() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        ws.useNonBlockingMode(0);
        ws.send(new WebSocketMessage(WebSocketMessage.OPCODE_CLOSE, new byte[]{0x0F, (byte) 0xA1}));
        assertThrows(IOException.class, () -> ws.send(WebSocketMessage.create("after")));
        p[0].setSoTimeout(3000);
        assertEquals(4001, readFrame(p[0].getInputStream()).closeCode());
        send(p[0], clientFrame(0x88, new byte[]{0x0F, (byte) 0xA1}));
        Thread.sleep(300);
        assertEquals(4001, ws.getCloseInfo().getLocalStatusCode());
        assertTrue(ws.getCloseInfo().isClean());
        p[0].close();
    }

    @Test
    void throwingListenersDontBreakTheConnection() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        BlockingQueue<String> events = new LinkedBlockingQueue<>();
        ws.addListener(new WebSocketListener() {
            @Override
            public void receivedMessage(SimpleWebsocket s, WebSocketMessage m) {
                throw new RuntimeException("listener bug");
            }

            @Override
            public void socketClosed(SimpleWebsocket s, WebSocketCloseInfo info) {
                throw new RuntimeException("listener bug");
            }
        });
        ws.addListener(new WebSocketListener() {
            @Override
            public void receivedMessage(SimpleWebsocket s, WebSocketMessage m) {
                if (m.isText()) events.add(m.getText());
            }

            @Override
            public void socketClosed(SimpleWebsocket s) {
                events.add("closed");
            }
        });
        ws.useNonBlockingMode(-5); // negative means no pings
        assertEquals(0, ws.getPingInterval());
        send(p[0], clientFrame(0x81, "a".getBytes()), clientFrame(0x81, "b".getBytes()), clientFrame(0x88, new byte[0]));
        assertEquals("a", events.poll(3, TimeUnit.SECONDS));
        assertEquals("b", events.poll(3, TimeUnit.SECONDS));
        assertEquals("closed", events.poll(3, TimeUnit.SECONDS), "other listeners are still called");
        p[0].close();
    }

    @Test
    void interruptedOutgoingThreadClosesTheConnection() throws Exception {
        Socket[] p = socketPair();
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        BlockingQueue<Thread> threads = new LinkedBlockingQueue<>();
        ws.useNonBlockingMode(0, true, r -> {
            Thread t = new Thread(r);
            threads.add(t);
            return t;
        });
        threads.poll(); // incoming
        Thread outgoing = threads.poll();
        Thread.sleep(100);
        outgoing.interrupt();
        outgoing.join(3000);
        assertFalse(ws.isOpen());
        assertTrue(p[1].isClosed());
        p[0].close();
    }

    @Test
    void failingWhilePeerResets() throws Exception {
        // After a protocol error, unread input is discarded for a moment; a reset from the peer during that ends it.
        Socket[] p = socketPair();
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        send(p[0], frame(0x81, false, "x".getBytes()), new byte[1000]);
        p[0].setSoLinger(true, 0);
        p[0].close(); // reset
        assertNull(ws.read());
        assertEquals(1002, ws.getCloseInfo().getLocalStatusCode());
    }
}
