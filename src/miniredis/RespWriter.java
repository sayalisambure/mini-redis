package miniredis;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

/** Serialises a {@link Reply} into the Redis wire format (RESP2). */
final class RespWriter {

    private static final byte[] CRLF = {'\r', '\n'};

    private RespWriter() {}

    static void write(OutputStream out, Reply reply) throws IOException {
        switch (reply) {
            case Reply.Simple s -> line(out, "+" + s.text());
            case Reply.Err e -> line(out, "-" + e.message());
            case Reply.Int i -> line(out, ":" + i.value());
            case Reply.Bulk b -> {
                if (b.text() == null) {
                    line(out, "$-1");
                } else {
                    byte[] data = b.text().getBytes(StandardCharsets.UTF_8);
                    line(out, "$" + data.length); // length is in bytes, not characters
                    out.write(data);
                    out.write(CRLF);
                }
            }
            case Reply.Arr a -> {
                line(out, "*" + a.items().size());
                for (Reply item : a.items()) write(out, item);
            }
        }
    }

    private static void line(OutputStream out, String text) throws IOException {
        out.write(text.getBytes(StandardCharsets.UTF_8));
        out.write(CRLF);
    }
}
