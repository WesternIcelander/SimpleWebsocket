package io.siggi.simplewebsocket;

import io.siggi.http.HTTPRequest;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

class SimpleWebsocketUtil {
    // Limits on the server's handshake response, so a misbehaving server can't make the client buffer forever.
    private static final int MAX_LINE_LENGTH = 8192;
    private static final int MAX_HEADER_COUNT = 100;

    private SimpleWebsocketUtil() {
    }

    static boolean isWebsocketRequest(HTTPRequest request) {
        // Connection and Upgrade are comma separated lists, e.g. Firefox sends "Connection: keep-alive, Upgrade".
        return hasToken(request.getHeader("Connection"), "Upgrade")
                && hasToken(request.getHeader("Upgrade"), "websocket")
                && request.getHeader("Sec-WebSocket-Key") != null;
    }

    /**
     * Split comma separated header values into their trimmed, non-empty elements.
     */
    static List<String> splitList(List<String> headerValues) {
        List<String> result = new ArrayList<>();
        for (String headerValue : headerValues) {
            if (headerValue == null) continue;
            for (String part : headerValue.split(",")) {
                part = part.trim();
                if (!part.isEmpty()) result.add(part);
            }
        }
        return result;
    }

    static boolean hasToken(String headerValue, String token) {
        if (headerValue == null) return false;
        for (String part : headerValue.split(",")) {
            if (part.trim().equalsIgnoreCase(token)) return true;
        }
        return false;
    }

    static Map<String, String> readHeaders(InputStream in) throws IOException {
        HashMap<String, String> map = new HashMap<>();
        String line;
        int count = 0;
        while ((line = readLine(in)) != null) {
            if (line.isEmpty())
                break;
            if (++count > MAX_HEADER_COUNT)
                throw new IOException("Too many headers in WebSocket handshake response");
            int colonPos = line.indexOf(":");
            if (colonPos >= 0) {
                String key = line.substring(0, colonPos).trim();
                String value = line.substring(colonPos + 1).trim();
                map.put(key.toLowerCase(), value);
            }
        }
        return map;
    }

    static String readLine(InputStream in) throws IOException {
        byte[] bytes = new byte[256];
        int c;
        int read = 0;
        boolean readSomething = false;
        while ((c = in.read()) != -1) {
            readSomething = true;
            if (c == 0x0A) {
                if (read > 0 && bytes[read - 1] == (byte) 0x0D) {
                    read -= 1;
                }
                break;
            }
            if (read >= MAX_LINE_LENGTH) {
                throw new IOException("Line too long in WebSocket handshake response");
            }
            if (read >= bytes.length) {
                bytes = Arrays.copyOf(bytes, bytes.length * 2);
            }
            bytes[read++] = (byte) c;
        }
        if (!readSomething) {
            return null;
        }
        return new String(bytes, 0, read, StandardCharsets.UTF_8);
    }

    static void write(OutputStream out, String text) throws IOException {
        out.write(text.getBytes(StandardCharsets.UTF_8));
        out.flush();
    }
}
