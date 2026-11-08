package io.siggi.simplewebsocket.autobahn;

import io.siggi.simplewebsocket.SimpleWebsocket;
import io.siggi.simplewebsocket.WebSocketConnector;

import java.io.IOException;
import java.net.URI;

/**
 * Client for the Autobahn test suite (fuzzingserver mode): runs every case against the fuzzing server, echoing what
 * it receives, then asks it to write the report. Run by autobahn/run.sh, not by mvn test.
 * <p>
 * Usage: AutobahnClient ws://127.0.0.1:9001 blocking|nonblocking|blocking-deflate|nonblocking-deflate
 */
public class AutobahnClient {
    public static void main(String[] args) throws Exception {
        String base = args[0];
        String agent = args[1];
        String agentName = "SimpleWebsocket-" + agent;
        WebSocketConnector connector = AutobahnServer.configure(new WebSocketConnector(), agent);
        SimpleWebsocket counter = connector.connect(new URI(base + "/getCaseCount"));
        int cases = Integer.parseInt(counter.read().getText());
        counter.close();
        System.out.println(agentName + ": " + cases + " cases");
        for (int i = 1; i <= cases; i++) {
            SimpleWebsocket ws;
            try {
                ws = connector.connect(new URI(base + "/runCase?case=" + i + "&agent=" + agentName));
            } catch (IOException e) {
                System.out.println("case " + i + ": connecting failed: " + e);
                continue;
            }
            AutobahnServer.serve(ws, agent);
        }
        SimpleWebsocket report = connector.connect(new URI(base + "/updateReports?agent=" + agentName));
        while (report.read() != null) {
        }
        System.out.println(agentName + ": done");
    }
}
