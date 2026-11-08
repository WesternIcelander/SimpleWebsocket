package io.siggi.simplewebsocket;

/**
 * Receives messages in non-blocking mode. Only {@link #receivedMessage} has to be implemented, so a lambda works.
 */
public interface WebSocketListener {
    /**
     * Called for each message received, on the connection's incoming thread.
     */
    void receivedMessage(SimpleWebsocket socket, WebSocketMessage message);

    /**
     * Called once when the connection has closed. Implement this or {@link #socketClosed(SimpleWebsocket)}.
     *
     * @param socket    the connection
     * @param closeInfo why and how it closed
     */
    default void socketClosed(SimpleWebsocket socket, WebSocketCloseInfo closeInfo) {
        socketClosed(socket);
    }

    /**
     * Called once when the connection has closed, unless {@link #socketClosed(SimpleWebsocket, WebSocketCloseInfo)}
     * is overridden.
     *
     * @param socket the connection
     */
    default void socketClosed(SimpleWebsocket socket) {
    }
}
