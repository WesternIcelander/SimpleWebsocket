package io.siggi.simplewebsocket;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests of the parts that don't need a connection.
 */
class UnitTest {

    @Test
    void acceptKeyMatchesRfcExample() {
        // RFC 6455 section 1.3
        assertEquals("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=", Util.generateExpectedResponse("dGhlIHNhbXBsZSBub25jZQ=="));
    }

    @Test
    void nonceIsRandom16Bytes() {
        String a = Util.generateNonce();
        assertEquals(16, java.util.Base64.getDecoder().decode(a).length);
        assertNotEquals(a, Util.generateNonce());
    }

    private static byte[] b(int... bytes) {
        byte[] r = new byte[bytes.length];
        for (int i = 0; i < bytes.length; i++) r[i] = (byte) bytes[i];
        return r;
    }

    @Test
    void utf8Validation() {
        Object[][] cases = {
                {b('h', 'i'), true}, {b(0xC3, 0xA9), true}, {b(0xE2, 0x82, 0xAC), true},
                {b(0xF0, 0x9F, 0x98, 0x80), true}, {b(0xF4, 0x8F, 0xBF, 0xBF), true}, {b(0xED, 0x9F, 0xBF), true},
                {b(0x80), false}, {b(0xC3), false}, {b(0xC0, 0xAF), false}, {b(0xC1, 0xBF), false},
                {b(0xE0, 0x80, 0xAF), false}, {b(0xED, 0xA0, 0x80), false}, {b(0xF0, 0x80, 0x80, 0xAF), false},
                {b(0xF4, 0x90, 0x80, 0x80), false}, {b(0xF5, 0x80, 0x80, 0x80), false}, {b(0xFF), false},
                {b(0xE2, 0x28, 0xA1), false},
        };
        for (Object[] c : cases) {
            byte[] bytes = (byte[]) c[0];
            boolean expected = (Boolean) c[1];
            assertEquals(expected, SimpleWebsocket.isValidUtf8(bytes, 0), Arrays.toString(bytes));
            Utf8Validator v = new Utf8Validator();
            assertEquals(expected, v.feed(bytes, 0, bytes.length) && v.isComplete(), "incremental " + Arrays.toString(bytes));
        }
        assertTrue(SimpleWebsocket.isValidUtf8(b(0xff, 'o', 'k'), 1), "offset");
    }

    @Test
    void utf8ValidatorAcrossChunks() {
        byte[] text = "a€😀é".getBytes(StandardCharsets.UTF_8);
        for (int split = 0; split <= text.length; split++) {
            Utf8Validator v = new Utf8Validator();
            assertTrue(v.feed(text, 0, split));
            assertEquals(split == text.length || isBoundary(text, split), v.isComplete());
            assertTrue(v.feed(text, split, text.length - split));
            assertTrue(v.isComplete());
        }
        Utf8Validator v = new Utf8Validator();
        assertTrue(v.feed(b(0xF0), 0, 1));
        assertFalse(v.feed(b(0x80), 0, 1), "overlong 4-byte rejected on its second byte");
        v.reset();
        assertTrue(v.feed(b('x'), 0, 1));
        assertTrue(v.isComplete());
    }

    private static boolean isBoundary(byte[] text, int index) {
        return (text[index] & 0xC0) != 0x80;
    }

    // ---- permessage-deflate negotiation ----

    @Test
    void serverNegotiation() {
        assertNull(PerMessageDeflate.negotiateServer(null));
        assertNull(PerMessageDeflate.negotiateServer(Collections.singletonList("x-other")));
        assertEquals("permessage-deflate",
                PerMessageDeflate.negotiateServer(Collections.singletonList("permessage-deflate; client_max_window_bits")).responseHeader);
        assertEquals("permessage-deflate; server_no_context_takeover; server_max_window_bits=10",
                PerMessageDeflate.negotiateServer(Collections.singletonList(
                        "permessage-deflate; server_max_window_bits=\"10\"; server_no_context_takeover; client_no_context_takeover")).responseHeader);
        // invalid offers are skipped, the next one is used
        assertEquals("permessage-deflate", PerMessageDeflate.negotiateServer(Arrays.asList(
                "permessage-deflate; server_max_window_bits=7, permessage-deflate; unknown",
                "permessage-deflate; server_max_window_bits; x", "permessage-deflate; client_max_window_bits=99",
                "permessage-deflate; server_no_context_takeover=1", "permessage-deflate; server_no_context_takeover; server_no_context_takeover",
                "permessage-deflate")).responseHeader);
        assertNull(PerMessageDeflate.negotiateServer(Collections.singletonList("permessage-deflate; server_max_window_bits=abc")));
    }

    @Test
    void clientNegotiation() throws IOException {
        assertNull(PerMessageDeflate.negotiateClient(null));
        assertNull(PerMessageDeflate.negotiateClient(Collections.<String>emptyList()));
        assertNull(PerMessageDeflate.negotiateClient(Collections.singletonList(" ")));
        assertNotNull(PerMessageDeflate.negotiateClient(Collections.singletonList(
                "permessage-deflate; server_no_context_takeover; client_no_context_takeover; server_max_window_bits=12; client_max_window_bits=9")));
        String[] invalid = {"x-other", "permessage-deflate, permessage-deflate", "permessage-deflate; foo",
                "permessage-deflate; client_max_window_bits", "permessage-deflate; server_max_window_bits=16",
                "permessage-deflate; server_no_context_takeover=1", "permessage-deflate; client_no_context_takeover=1",
                "permessage-deflate; client_no_context_takeover; client_no_context_takeover"};
        for (String response : invalid) {
            assertThrows(IOException.class, () -> PerMessageDeflate.negotiateClient(Collections.singletonList(response)), response);
        }
    }

    // ---- permessage-deflate compression ----

    @Test
    void compressionRoundTripsRandomMessagesAndFragments() throws Exception {
        Random r = new Random(42);
        for (String params : new String[]{"permessage-deflate", "permessage-deflate; client_no_context_takeover"}) {
            PerMessageDeflate tx = PerMessageDeflate.negotiateClient(Collections.singletonList(params));
            PerMessageDeflate rx = PerMessageDeflate.negotiateClient(Collections.singletonList("permessage-deflate"));
            for (int m = 0; m < 2000; m++) {
                int fragments = r.nextInt(4) + 1;
                ByteArrayOutputStream expected = new ByteArrayOutputStream();
                ByteArrayOutputStream got = new ByteArrayOutputStream();
                for (int f = 0; f < fragments; f++) {
                    int len = r.nextInt(3) == 0 ? 0 : r.nextInt(300);
                    byte[] d = new byte[len];
                    for (int i = 0; i < len; i++) d[i] = (byte) ('a' + r.nextInt(r.nextBoolean() ? 3 : 26));
                    expected.write(d);
                    boolean last = f == fragments - 1;
                    ByteArrayOutputStream out = new ByteArrayOutputStream();
                    rx.decompress(tx.compress(d, 0, len, last), last, out, 1 << 20);
                    got.write(out.toByteArray());
                }
                assertArrayEquals(expected.toByteArray(), got.toByteArray(), params + " message " + m);
            }
            tx.end();
            rx.end();
            assertThrows(IOException.class, () -> tx.compress(new byte[1], 0, 1, true));
            assertThrows(IOException.class, () -> rx.decompress(new byte[1], true, new ByteArrayOutputStream(), 10));
        }
    }

    @Test
    void decompressionLimitAndCorruptData() throws Exception {
        PerMessageDeflate tx = PerMessageDeflate.negotiateClient(Collections.singletonList("permessage-deflate"));
        byte[] zeros = new byte[100000];
        byte[] compressed = tx.compress(zeros, 0, zeros.length, true);
        assertTrue(compressed.length < 1000);
        PerMessageDeflate rx = PerMessageDeflate.negotiateClient(Collections.singletonList("permessage-deflate"));
        assertThrows(PerMessageDeflate.TooBigException.class,
                () -> rx.decompress(compressed, true, new ByteArrayOutputStream(), 50000));
        PerMessageDeflate rx2 = PerMessageDeflate.negotiateClient(Collections.singletonList("permessage-deflate"));
        assertThrows(java.util.zip.DataFormatException.class,
                () -> rx2.decompress(b(0xff, 0xff, 0x12), true, new ByteArrayOutputStream(), 50000));
    }

    @Test
    void decompressesStreamEndedWithBfinal() throws Exception {
        // A peer may end each message's deflate stream (BFINAL), then the next message starts a new stream.
        PerMessageDeflate rx = PerMessageDeflate.negotiateClient(Collections.singletonList("permessage-deflate"));
        for (String text : new String[]{"first", "second"}) {
            java.util.zip.Deflater d = new java.util.zip.Deflater(6, true);
            d.setInput(text.getBytes(StandardCharsets.UTF_8));
            d.finish();
            byte[] buf = new byte[100];
            int n = d.deflate(buf);
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            rx.decompress(Arrays.copyOf(buf, n), true, out, 1000);
            assertEquals(text, out.toString("UTF-8"));
        }
    }

    @Test
    void windowLimitedCompression() throws Exception {
        PerMessageDeflate limited = PerMessageDeflate.negotiateClient(Collections.singletonList("permessage-deflate; client_max_window_bits=9"));
        assertTrue(limited.canCompress(512));
        assertFalse(limited.canCompress(513));
        assertFalse(limited.canCompressStream());
        PerMessageDeflate full = PerMessageDeflate.negotiateClient(Collections.singletonList("permessage-deflate"));
        assertTrue(full.canCompress(Integer.MAX_VALUE));
        assertTrue(full.canCompressStream());
    }

    // ---- Public value classes ----

    @Test
    void messages() {
        WebSocketMessage text = WebSocketMessage.create("héllo");
        assertTrue(text.isText());
        assertFalse(text.isBinary());
        assertFalse(text.isControlMessage());
        assertEquals("héllo", text.getText());
        assertEquals(6, text.getLength());

        byte[] data = {1, 2, 3};
        WebSocketMessage bin = WebSocketMessage.create(data);
        data[0] = 9;
        assertEquals(1, bin.getBytes()[0], "create copies the array");
        bin.getBytes()[1] = 9;
        assertEquals(2, bin.getBytes()[1], "getBytes returns a copy");
        byte[] two = new byte[2];
        bin.getBytes(two);
        assertArrayEquals(new byte[]{1, 2}, two);

        assertThrows(IllegalArgumentException.class, () -> WebSocketMessage.create(WebSocketMessage.OPCODE_TEXT));
        WebSocketMessage ping = WebSocketMessage.create(WebSocketMessage.OPCODE_PING);
        assertTrue(ping.isControlMessage());
        assertEquals(WebSocketMessage.OPCODE_PONG, WebSocketMessage.createPong(ping).getOpcode());
        assertThrows(IllegalArgumentException.class, () -> WebSocketMessage.createPong(text));

        WebSocketMessage close = new WebSocketMessage(WebSocketMessage.OPCODE_CLOSE, b(0x0F, 0xA0, 'b', 'y', 'e'));
        assertEquals(4000, close.getCloseStatusCode());
        assertEquals("bye", close.getCloseReason());
        WebSocketMessage emptyClose = WebSocketMessage.create(WebSocketMessage.OPCODE_CLOSE);
        assertEquals(1005, emptyClose.getCloseStatusCode());
        assertEquals("", emptyClose.getCloseReason());
        assertThrows(IllegalStateException.class, text::getCloseStatusCode);
        assertThrows(IllegalStateException.class, text::getCloseReason);
    }

    @Test
    void headers() {
        WebsocketHeaders h = new WebsocketHeaders().setHeader("X-A", "1").addHeader("X-A", "2").addHeader("X-B", "3");
        assertEquals("1", h.getHeader("X-A"));
        assertEquals(Arrays.asList("1", "2"), h.getHeaderList("X-A"));
        assertNull(h.getHeader("X-None"));
        assertEquals("Upgrade", h.getHeader("Connection"));
        assertEquals(Arrays.asList("3"), h.getHeaders().get("X-B"));
    }

    @Test
    void closeInfo() {
        WebSocketCloseInfo none = new WebSocketCloseInfo(null, new byte[0], false, false, null);
        assertEquals(WebSocketCloseInfo.NO_CLOSE_FRAME, none.getRemoteStatusCode());
        assertEquals(WebSocketCloseInfo.NO_STATUS, none.getLocalStatusCode());
        assertEquals("", none.getRemoteReason());
        assertEquals("", none.getLocalReason());
        WebSocketCloseInfo full = new WebSocketCloseInfo(b(0x03, 0xE8, 'o', 'k'), b(0x03, 0xE9), true, true, null);
        assertEquals(1000, full.getRemoteStatusCode());
        assertEquals("ok", full.getRemoteReason());
        assertEquals(1001, full.getLocalStatusCode());
        assertTrue(full.isClean());
        assertTrue(full.isInitiatedByPeer());
        assertTrue(full.toString().contains("remote=1000 \"ok\""));
    }

    @Test
    void settingsValidation() {
        WebSocketConnector c = new WebSocketConnector();
        assertThrows(IllegalArgumentException.class, () -> c.setMaxPayloadLength(-1));
        assertThrows(IllegalArgumentException.class, () -> c.setMaxMessageSize(-1));
        assertThrows(IllegalArgumentException.class, () -> c.setReadTimeout(-1));
        assertThrows(IllegalArgumentException.class, () -> c.setWriteTimeout(-1));
        assertThrows(IllegalArgumentException.class, () -> c.setMaxQueuedBytes(-1));
        assertThrows(IllegalArgumentException.class, () -> c.setPingInterval(-1));
        assertThrows(IllegalArgumentException.class, () -> c.setConnectTimeout(-1));
        assertThrows(IllegalArgumentException.class, () -> c.setHandshakeTimeout(-1));
        assertThrows(IllegalArgumentException.class, () -> c.setMaxRedirects(-1));
        for (String bad : new String[]{"", "a b", "a,b", "a/b", "é"}) {
            assertThrows(IllegalArgumentException.class, () -> c.setSubprotocols(bad), bad);
        }
        assertEquals(SimpleWebsocket.MAX_SIZE_LIMIT, c.setMaxMessageSize(Long.MAX_VALUE).getMaxMessageSize());
        assertEquals(SimpleWebsocket.MAX_SIZE_LIMIT, c.setMaxPayloadLength(Long.MAX_VALUE).getMaxPayloadLength());

        // getters reflect setters
        javax.net.ssl.SSLSocketFactory factory = (javax.net.ssl.SSLSocketFactory) javax.net.ssl.SSLSocketFactory.getDefault();
        java.net.Proxy proxy = new java.net.Proxy(java.net.Proxy.Type.HTTP, java.net.InetSocketAddress.createUnresolved("p", 1));
        c.setReadTimeout(1).setWriteTimeout(2).setMaxQueuedBytes(3).setPingInterval(4).setConnectTimeout(5)
                .setHandshakeTimeout(6).setMaxRedirects(7).setHandleIncomingPingsAutomatically(false)
                .setAllowIncomingCompression(false).setCompressOutgoing(true).setSubprotocols("a", "b")
                .setSslSocketFactory(factory).setHostnameVerification(false).setProxy(proxy).setProxyAuthorization("x");
        assertEquals(1, c.getReadTimeout());
        assertEquals(2, c.getWriteTimeout());
        assertEquals(3, c.getMaxQueuedBytes());
        assertEquals(4, c.getPingInterval());
        assertEquals(5, c.getConnectTimeout());
        assertEquals(6, c.getHandshakeTimeout());
        assertEquals(7, c.getMaxRedirects());
        assertFalse(c.isHandlingIncomingPingsAutomatically());
        assertFalse(c.isAllowingIncomingCompression());
        assertTrue(c.isCompressingOutgoing());
        assertEquals(Arrays.asList("a", "b"), c.getSubprotocols());
        assertSame(factory, c.getSslSocketFactory());
        assertFalse(c.isHostnameVerification());
        assertSame(proxy, c.getProxy());
        assertEquals("x", c.getProxyAuthorization());
        assertNull(c.setProxy(java.net.Proxy.NO_PROXY).getProxy());
        assertNull(c.setSslContext(null).getSslSocketFactory());

        WebSocketAcceptor a = new WebSocketAcceptor().setRequireSameOrigin(true).setAllowedOrigins("HTTPS://X.com:443/")
                .setAllowMissingOrigin(false).setOriginChecker(o -> true);
        assertTrue(a.isRequiringSameOrigin());
        assertEquals(Collections.singletonList("https://x.com"), a.getAllowedOrigins());
        assertFalse(a.isAllowingMissingOrigin());
        assertNotNull(a.getOriginChecker());
    }

    @Test
    void deflateDataAfterTheEndOfTheStream() throws Exception {
        java.util.zip.Deflater d = new java.util.zip.Deflater(6, true);
        d.setInput("done".getBytes(StandardCharsets.UTF_8));
        d.finish();
        byte[] buf = new byte[100];
        byte[] finished = Arrays.copyOf(buf, d.deflate(buf));
        // a fragment after a fragment that ended the deflate stream: empty is fine, data is not
        PerMessageDeflate rx = PerMessageDeflate.negotiateClient(Collections.singletonList("permessage-deflate"));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        rx.decompress(finished, false, out, 1000);
        rx.decompress(new byte[0], true, out, 1000);
        assertEquals("done", out.toString("UTF-8"));
        PerMessageDeflate rx2 = PerMessageDeflate.negotiateClient(Collections.singletonList("permessage-deflate"));
        rx2.decompress(finished, false, new ByteArrayOutputStream(), 1000);
        assertThrows(java.util.zip.DataFormatException.class, () -> rx2.decompress(b(1, 2), true, new ByteArrayOutputStream(), 1000));
        // the stream ends and more data follows in the same frame
        PerMessageDeflate rx3 = PerMessageDeflate.negotiateClient(Collections.singletonList("permessage-deflate"));
        assertThrows(java.util.zip.DataFormatException.class, () -> rx3.decompress(concatBytes(finished, b(1, 2, 3)), true, new ByteArrayOutputStream(), 1000));
    }

    private static byte[] concatBytes(byte[] x, byte[] y) {
        byte[] r = Arrays.copyOf(x, x.length + y.length);
        System.arraycopy(y, 0, r, x.length, y.length);
        return r;
    }

    @Test
    void negotiationEdgeCases() throws IOException {
        assertNull(PerMessageDeflate.negotiateServer(Collections.singletonList("permessage-deflate; server_max_window_bits=1a")));
        assertEquals("permessage-deflate", PerMessageDeflate.negotiateServer(Arrays.asList(null, "permessage-deflate")).responseHeader);
        assertNull(PerMessageDeflate.negotiateClient(Arrays.asList((String) null)));
        assertEquals(Arrays.asList("a", "b", "c"), SimpleWebsocketUtil.splitList(Arrays.asList("a, b", null, " ,c")));
        java.util.Map<String, java.util.List<String>> headers = new java.util.HashMap<>();
        headers.put("X", Arrays.asList("1"));
        headers.put(null, Arrays.asList("HTTP/1.1 101"));
        headers.put("Y", null);
        assertEquals(Collections.singleton("X"), SimpleWebsocketUtil.immutableHeaders(headers).keySet());
        assertFalse(SimpleWebsocketUtil.hasToken("keep-alive", "Upgrade"));
        assertFalse(SimpleWebsocketUtil.hasToken(null, "Upgrade"));
        WebsocketHeaders h = new WebsocketHeaders();
        h.getHeaders().put("Empty", new java.util.ArrayList<>());
        assertNull(h.getHeader("Empty"));
        assertThrows(IllegalArgumentException.class, () -> new WebSocketConnector().setSubprotocols((String) null));
    }
}
