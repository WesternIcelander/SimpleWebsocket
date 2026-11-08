package io.siggi.simplewebsocket.autobahn;

import io.siggi.http.HTTPServer;
import io.siggi.http.HTTPServerBuilder;
import io.siggi.simplewebsocket.SimpleWebsocket;
import io.siggi.simplewebsocket.WebSocketAcceptor;
import io.siggi.simplewebsocket.WebSocketListener;
import io.siggi.simplewebsocket.WebSocketMessage;
import io.siggi.simplewebsocket.WebSocketSettings;

import java.io.IOException;
import java.net.ServerSocket;

/**
 * Echo server for the Autobahn test suite (fuzzingclient mode). Run by autobahn/run.sh, not by mvn test.
 * <p>
 * Serves /blocking, /nonblocking, /blocking-deflate and /nonblocking-deflate; the -deflate ones also compress what
 * they send.
 */
public class AutobahnServer {
    public static final String[] AGENTS = {"blocking", "nonblocking", "blocking-deflate", "nonblocking-deflate"};

    /**
     * Autobahn sends messages of up to 16 MiB, so raise the limits.
     */
    static <T extends WebSocketSettings<T>> T configure(T settings, String agent) {
        return settings.setMaxPayloadLength(64L << 20).setMaxMessageSize(64L << 20).setMaxQueuedBytes(256L << 20)
                .setReadTimeout(60000).setCompressOutgoing(agent.endsWith("-deflate"));
    }

    static WebSocketMessage echo(WebSocketMessage m) {
        return m.isText() ? WebSocketMessage.create(m.getText()) : WebSocketMessage.create(m.getBytes());
    }

    /**
     * Echo everything until the connection closes, in the mode the agent name asks for.
     */
    static void serve(SimpleWebsocket ws, String agent) throws IOException, InterruptedException {
        if (agent.startsWith("nonblocking")) {
            Object done = new Object();
            boolean[] closed = {false};
            ws.addListener(new WebSocketListener() {
                @Override
                public void receivedMessage(SimpleWebsocket s, WebSocketMessage m) {
                    if (m.isText() || m.isBinary()) {
                        try {
                            s.send(echo(m));
                        } catch (IOException ignored) {
                        }
                    }
                }

                @Override
                public void socketClosed(SimpleWebsocket s) {
                    synchronized (done) {
                        closed[0] = true;
                        done.notifyAll();
                    }
                }
            });
            ws.useNonBlockingMode(0);
            synchronized (done) {
                long deadline = System.currentTimeMillis() + 120000;
                while (!closed[0] && System.currentTimeMillis() < deadline) done.wait(1000);
            }
        } else {
            try {
                WebSocketMessage m;
                while ((m = ws.read()) != null) {
                    if (m.isText() || m.isBinary()) ws.send(echo(m));
                }
            } catch (IOException e) {
                ws.close();
            }
        }
    }

    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 9002;
        HTTPServer server = new HTTPServerBuilder().build();
        for (String agent : AGENTS) {
            WebSocketAcceptor acceptor = configure(new WebSocketAcceptor(), agent);
            server.responderRegistry.register("/" + agent, request -> serve(acceptor.accept(request), agent), true, false);
        }
        ServerSocket serverSocket = new ServerSocket(port);
        System.out.println("Autobahn echo server listening on port " + port);
        while (true) server.handle(serverSocket.accept());
    }
}
