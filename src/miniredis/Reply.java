package miniredis;

import java.util.List;

/**
 * What the server sends back to a client. One variant per RESP data type, so the
 * writer can use an exhaustive {@code switch} and the compiler flags any case we forget.
 */
public sealed interface Reply {

    /** {@code +OK} style status line. */
    record Simple(String text) implements Reply {}

    /** {@code -ERR ...} style error. The message includes its prefix (ERR, WRONGTYPE, ...). */
    record Err(String message) implements Reply {}

    /** {@code :42} style integer. */
    record Int(long value) implements Reply {}

    /** Binary-safe string. A {@code null} text is the RESP "nil" value. */
    record Bulk(String text) implements Reply {}

    /** Array of nested replies. */
    record Arr(List<Reply> items) implements Reply {}

    Reply OK = new Simple("OK");
    Reply NIL = new Bulk(null);

    static Reply err(String message) {
        return new Err("ERR " + message);
    }
}
