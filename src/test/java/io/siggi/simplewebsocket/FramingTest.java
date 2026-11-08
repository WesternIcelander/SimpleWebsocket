package io.siggi.simplewebsocket;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.util.Arrays;
import java.util.Random;

import static io.siggi.simplewebsocket.TestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Frame parsing and protocol checks, with a raw socket on the other side.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class FramingTest {
    private static final byte[] HI = {'h', 'i'};

    /**
     * Feed raw bytes to a SimpleWebsocket and collect what read() returns and the close frame it sends back.
     */
    private static final class Run {
        final StringBuilder opcodes = new StringBuilder();
        Frame reply;
        Exception readError;
    }

    private static Run run(byte[] input, boolean wsIsClient, boolean shutdownAfter) throws IOException {
        Socket[] pair = socketPair();
        Socket raw = pair[0];
        SimpleWebsocket ws = new SimpleWebsocket(pair[1], wsIsClient);
        ws.setPingInterval(0);
        raw.getOutputStream().write(input);
        if (shutdownAfter) raw.shutdownOutput();
        Run run = new Run();
        try {
            WebSocketMessage m;
            while ((m = ws.read()) != null) run.opcodes.append(m.getOpcode()).append(',');
        } catch (Exception e) {
            run.readError = e;
        }
        raw.setSoTimeout(3000);
        try {
            run.reply = readFrame(raw.getInputStream());
        } catch (IOException e) {
            run.reply = null;
        }
        raw.close();
        return run;
    }

    private static void assertClosedWith(int code, byte[] input) throws IOException {
        Run r = run(input, false, false);
        assertNotNull(r.reply, "expected a close frame");
        assertEquals(8, r.reply.opcode());
        assertEquals(code, r.reply.closeCode(), r.reply.closeReason());
    }

    @Test
    void protocolViolationsFailWith1002() throws IOException {
        assertClosedWith(1002, clientFrame(0xC1, HI)); // RSV1 without compression
        assertClosedWith(1002, clientFrame(0xA1, HI)); // RSV2
        assertClosedWith(1002, clientFrame(0x83, HI)); // reserved opcode
        assertClosedWith(1002, clientFrame(0x09, HI)); // fragmented ping
        assertClosedWith(1002, clientFrame(0x89, new byte[126])); // ping over 125 bytes
        assertClosedWith(1002, frame(0x81, false, HI)); // unmasked frame from a client
        assertClosedWith(1002, clientFrame(0x80, HI)); // continuation without a message
        assertClosedWith(1002, concat(clientFrame(0x01, HI), clientFrame(0x81, HI))); // new message mid-message
    }

    @Test
    void closeFrameReasonExplainsTheViolation() throws IOException {
        Run r = run(frame(0x81, false, HI), false, false);
        assertEquals("Unmasked frame from client", r.reply.closeReason());
        r = run(clientFrame(0x83, HI), false, false);
        assertEquals("Unknown opcode 3", r.reply.closeReason());
    }

    @Test
    void clientRejectsMaskedFrameFromServer() throws IOException {
        Run r = run(clientFrame(0x81, HI), true, false);
        assertEquals(1002, r.reply.closeCode());
        assertEquals("Masked frame from server", r.reply.closeReason());
    }

    @Test
    void truncatedFrameEndsTheConnection() throws IOException {
        Run r = run(new byte[]{(byte) 0x81, (byte) (0x80 | 127), 0, 0, 1}, false, true);
        assertEquals("", r.opcodes.toString());
        assertNull(r.readError);
        r = run(new byte[]{(byte) 0x81}, false, true);
        assertEquals("", r.opcodes.toString());
        r = run(new byte[]{(byte) 0x81, (byte) 0x85, 0, 0}, false, true); // mask key cut off
        assertEquals("", r.opcodes.toString());
        r = run(new byte[]{(byte) 0x81, (byte) 0x85, 0, 0, 0, 0, 'a'}, false, true); // payload cut off
        assertEquals("", r.opcodes.toString());
    }

    @Test
    void fragmentsWithInterleavedPing() throws IOException {
        Run r = run(concat(clientFrame(0x01, HI), clientFrame(0x89, HI), clientFrame(0x80, HI), clientFrame(0x82, HI)), false, true);
        assertEquals("1,2,", r.opcodes.toString(), "the ping is answered, not returned");
        assertEquals(10, r.reply.opcode(), "pong");
        assertArrayEquals(HI, r.reply.payload);
    }

    @Test
    void fragmentedMessageIsReassembled() throws IOException {
        Socket[] p = socketPair();
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        ws.setHandleIncomingPingsAutomatically(false);
        send(p[0], clientFrame(0x01, "hel".getBytes()), clientFrame(0x89, "pi".getBytes()),
                clientFrame(0x00, "lo ".getBytes()), clientFrame(0x80, "world".getBytes()));
        WebSocketMessage ping = ws.read();
        assertEquals(9, ping.getOpcode(), "control frames pass through mid-message");
        assertEquals("pi", ping.getText());
        assertEquals("hello world", ws.read().getText());
        p[0].close();
    }

    @Test
    void largeFragmentedMessageReassembled() throws IOException {
        Socket[] p = socketPair();
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        byte[] part = new byte[16000];
        Arrays.fill(part, (byte) 'x');
        send(p[0], clientFrame(0x01, part), clientFrame(0x00, part), clientFrame(0x00, part), clientFrame(0x00, part),
                clientFrame(0x00, part), clientFrame(0x80, part), clientFrame(0x81, HI));
        assertEquals(96000, ws.read().getLength());
        assertEquals("hi", ws.read().getText(), "the buffer is usable after a large message");
        p[0].close();
    }

    @Test
    void utf8Checks() throws IOException {
        assertClosedWith(1007, clientFrame(0x81, new byte[]{(byte) 0xC0, (byte) 0xAF}));
        Run r = run(clientFrame(0x82, new byte[]{(byte) 0xC0, (byte) 0xAF}), false, true);
        assertEquals("2,", r.opcodes.toString(), "the same bytes are fine as binary");
        r = run(concat(clientFrame(0x01, new byte[]{(byte) 0xF0, (byte) 0x9F}),
                clientFrame(0x80, new byte[]{(byte) 0x98, (byte) 0x80})), false, true);
        assertEquals("1,", r.opcodes.toString(), "a character split across fragments is valid");
        assertClosedWith(1007, clientFrame(0x81, new byte[]{'a', (byte) 0xE2, (byte) 0x82})); // incomplete at the end
    }

    @Test
    void invalidUtf8FailsBeforeTheMessageEnds() throws IOException {
        Socket[] p = socketPair();
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        new Thread(() -> {
            try {
                ws.read();
            } catch (IOException ignored) {
            }
        }).start();
        // No final frame is sent: the connection must fail on the bad fragment.
        send(p[0], clientFrame(0x01, "ok".getBytes()), clientFrame(0x00, new byte[]{(byte) 0xC0, (byte) 0x80}));
        p[0].setSoTimeout(3000);
        assertEquals(1007, readFrame(p[0].getInputStream()).closeCode());
        p[0].close();
    }

    @Test
    void closeFrames() throws IOException {
        Run r = run(clientFrame(0x88, new byte[]{0x03, (byte) 0xE8, 'b', 'y', 'e'}), false, false);
        assertEquals("8,", r.opcodes.toString(), "the close is returned, then read() returns null");
        assertEquals(1000, r.reply.closeCode(), "the code is echoed");
        r = run(clientFrame(0x88, new byte[0]), false, false);
        assertEquals(8, r.reply.opcode());
        assertEquals(0, r.reply.payload.length, "an empty close is answered with an empty close");
        r = run(clientFrame(0x88, new byte[]{0x0F, (byte) 0xA0}), false, false);
        assertEquals(4000, r.reply.closeCode());
        assertClosedWith(1002, clientFrame(0x88, new byte[]{0x03, (byte) 0xED})); // 1005 may not be sent
        assertClosedWith(1002, clientFrame(0x88, new byte[]{0x03, (byte) 0xE7})); // 999
        assertClosedWith(1002, clientFrame(0x88, new byte[]{0x07, (byte) 0xD0})); // 2000, unassigned
        assertClosedWith(1002, clientFrame(0x88, new byte[]{0x03})); // 1 byte payload
        assertClosedWith(1007, clientFrame(0x88, new byte[]{0x03, (byte) 0xE8, (byte) 0xC0, (byte) 0xAF}));
    }

    @Test
    void sizeLimits() throws Exception {
        // endless fragments against a 64 KiB message limit
        Socket[] p = socketPair();
        SimpleWebsocket ws = new SimpleWebsocket(p[1], false);
        ws.setMaxMessageSize(65536);
        OutputStream out = p[0].getOutputStream();
        Thread attacker = new Thread(() -> {
            try {
                out.write(clientFrame(0x01, new byte[16000]));
                while (true) out.write(clientFrame(0x00, new byte[16000]));
            } catch (IOException ignored) {
            }
        });
        attacker.start();
        assertNull(ws.read());
        assertEquals(1009, readFrame(p[0].getInputStream()).closeCode());
        attacker.join(5000);
        p[0].close();

        // a negative 64-bit length
        byte[] negative = {(byte) 0x82, (byte) (0x80 | 127), -1, -1, -1, -1, -1, -1, -1, -1};
        assertClosedWith(1009, negative);
        // a single frame over the frame limit (16 KiB by default)
        assertClosedWith(1009, clientFrame(0x82, new byte[16385]));
        Run r = run(clientFrame(0x82, new byte[16384]), false, true);
        assertEquals("2,", r.opcodes.toString(), "exactly at the limit is fine");
    }

    @Test
    void roundTripsAllLengthEncodings() throws IOException {
        Socket[] p = socketPair();
        SimpleWebsocket server = new SimpleWebsocket(p[1], false);
        SimpleWebsocket client = new SimpleWebsocket(p[0], true);
        for (SimpleWebsocket w : new SimpleWebsocket[]{server, client}) {
            w.setMaxPayloadLength(1 << 20);
            w.setMaxMessageSize(1 << 20);
        }
        Random r = new Random(1);
        for (int size : new int[]{0, 1, 125, 126, 127, 65535, 65536, 200000}) {
            byte[] data = new byte[size];
            r.nextBytes(data);
            client.send(WebSocketMessage.create(data));
            WebSocketMessage atServer = server.read();
            server.send(WebSocketMessage.create(data));
            WebSocketMessage atClient = client.read();
            assertTrue(atServer.isBinary() && atClient.isBinary());
            assertArrayEquals(data, atServer.getBytes(), "client to server, " + size);
            assertArrayEquals(data, atClient.getBytes(), "server to client, " + size);
        }
        client.close();
    }

    @Test
    void clientMasksWithRandomKeys() throws IOException {
        Socket[] p = socketPair();
        SimpleWebsocket client = new SimpleWebsocket(p[0], true);
        client.send(WebSocketMessage.create("same"));
        client.send(WebSocketMessage.create("same"));
        byte[] buf = new byte[20];
        new java.io.DataInputStream(p[1].getInputStream()).readFully(buf);
        assertEquals((byte) 0x84, buf[1], "mask bit set");
        assertFalse(Arrays.equals(Arrays.copyOfRange(buf, 2, 6), Arrays.copyOfRange(buf, 12, 16)), "a new key per frame");
        p[1].close();
    }

    @Test
    @SuppressWarnings("deprecation")
    void deprecatedMaskMessage() throws IOException {
        Socket[] p = socketPair();
        SimpleWebsocket ws = new SimpleWebsocket(p[0], true);
        byte[] data = {1, 2, 3, 4, 5};
        assertArrayEquals(new byte[]{0, 0, 0, 0, 4}, ws.maskMessage(new byte[]{1, 2, 3, 4}, data));
        assertSame(data, ws.maskMessage(null, data));
        p[1].close();
    }
}
