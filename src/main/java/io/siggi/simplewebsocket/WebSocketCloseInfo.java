package io.siggi.simplewebsocket;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

/**
 * Why and how a connection closed. See {@link SimpleWebsocket#getCloseInfo()} and
 * {@link WebSocketListener#socketClosed(SimpleWebsocket, WebSocketCloseInfo)}.
 */
public final class WebSocketCloseInfo {
    /**
     * Pseudo status code: a close frame was sent or received without a status code.
     */
    public static final int NO_STATUS = 1005;
    /**
     * Pseudo status code: no close frame was sent or received.
     */
    public static final int NO_CLOSE_FRAME = 1006;

    private final byte[] remotePayload;
    private final byte[] localPayload;
    private final boolean clean;
    private final boolean initiatedByPeer;
    private final IOException error;

    WebSocketCloseInfo(byte[] remotePayload, byte[] localPayload, boolean clean, boolean initiatedByPeer,
                       IOException error) {
        this.remotePayload = remotePayload;
        this.localPayload = localPayload;
        this.clean = clean;
        this.initiatedByPeer = initiatedByPeer;
        this.error = error;
    }

    /**
     * @return the status code in the peer's close frame, {@link #NO_STATUS} if it had none, or
     * {@link #NO_CLOSE_FRAME} if the peer didn't send one
     */
    public int getRemoteStatusCode() {
        return statusCode(remotePayload);
    }

    /**
     * @return the reason in the peer's close frame, empty if none
     */
    public String getRemoteReason() {
        return reason(remotePayload);
    }

    /**
     * @return the status code of the close frame sent by this side, {@link #NO_STATUS} if it had none, or
     * {@link #NO_CLOSE_FRAME} if none was sent
     */
    public int getLocalStatusCode() {
        return statusCode(localPayload);
    }

    /**
     * @return the reason in the close frame sent by this side, empty if none
     */
    public String getLocalReason() {
        return reason(localPayload);
    }

    /**
     * @return true if both sides sent a close frame: the connection was closed on purpose and nothing was lost
     */
    public boolean isClean() {
        return clean;
    }

    /**
     * @return true if the peer sent its close frame before this side sent one
     */
    public boolean isInitiatedByPeer() {
        return initiatedByPeer;
    }

    /**
     * @return what caused an abnormal close, such as a {@link java.net.SocketTimeoutException} when the peer stopped
     * responding, the peer disconnecting without a close frame, a full send queue, or a protocol violation by the
     * peer; null if there was no error
     */
    public IOException getError() {
        return error;
    }

    private static int statusCode(byte[] payload) {
        if (payload == null) return NO_CLOSE_FRAME;
        if (payload.length < 2) return NO_STATUS;
        return ((payload[0] & 0xff) << 8) | (payload[1] & 0xff);
    }

    private static String reason(byte[] payload) {
        if (payload == null || payload.length <= 2) return "";
        return new String(payload, 2, payload.length - 2, StandardCharsets.UTF_8);
    }

    @Override
    public String toString() {
        return "WebSocketCloseInfo{remote=" + getRemoteStatusCode() + " \"" + getRemoteReason() + "\", local="
                + getLocalStatusCode() + " \"" + getLocalReason() + "\", clean=" + clean + ", initiatedByPeer="
                + initiatedByPeer + ", error=" + error + "}";
    }
}
