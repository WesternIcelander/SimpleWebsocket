package io.siggi.simplewebsocket;

/**
 * Incremental UTF-8 validation, so text can be checked frame by frame and a sequence split across frames is
 * handled. Rejects overlong encodings, surrogates and code points above U+10FFFF.
 */
final class Utf8Validator {
    private int remaining;
    private int lower = 0x80;
    private int upper = 0xBF;

    /**
     * @return false if the bytes can't be part of valid UTF-8
     */
    boolean feed(byte[] bytes, int offset, int length) {
        int end = offset + length;
        for (int i = offset; i < end; i++) {
            int c = bytes[i] & 0xff;
            if (remaining == 0) {
                if (c < 0x80) {
                    continue;
                }
                if (c >= 0xC2 && c <= 0xDF) {
                    remaining = 1;
                } else if (c >= 0xE0 && c <= 0xEF) {
                    remaining = 2;
                    if (c == 0xE0) lower = 0xA0; // overlong
                    if (c == 0xED) upper = 0x9F; // surrogates
                } else if (c >= 0xF0 && c <= 0xF4) {
                    remaining = 3;
                    if (c == 0xF0) lower = 0x90; // overlong
                    if (c == 0xF4) upper = 0x8F; // above U+10FFFF
                } else {
                    return false;
                }
            } else {
                if (c < lower || c > upper) {
                    return false;
                }
                remaining--;
                lower = 0x80;
                upper = 0xBF;
            }
        }
        return true;
    }

    /**
     * @return true if the input so far doesn't end in the middle of a character
     */
    boolean isComplete() {
        return remaining == 0;
    }

    void reset() {
        remaining = 0;
        lower = 0x80;
        upper = 0xBF;
    }
}
