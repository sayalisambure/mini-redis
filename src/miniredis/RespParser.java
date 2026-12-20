package miniredis;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Reads client commands off a socket. Understands the two formats Redis accepts:
 * RESP arrays of bulk strings (what every client library sends) and "inline" commands
 * (a plain text line, so you can drive the server with {@code nc} or {@code telnet}).
 */
final class RespParser {

    static final class ProtocolException extends IOException {
        private static final long serialVersionUID = 1L;

        ProtocolException(String message) {
            super(message);
        }
    }

    private static final int MAX_LINE = 64 * 1024;
    private static final int MAX_ARGS = 1_000_000;
    private static final int MAX_BULK = 64 * 1024 * 1024;

    private final BufferedInputStream in;

    RespParser(InputStream in) {
        this.in = new BufferedInputStream(in);
    }

    /** True if more bytes are already waiting, i.e. the client is pipelining commands. */
    boolean hasBufferedInput() throws IOException {
        return in.available() > 0;
    }

    /** Next command as a list of arguments, an empty list for a blank line, or {@code null} at EOF. */
    List<String> readCommand() throws IOException {
        String line = readLine();
        if (line == null) return null;
        if (line.isBlank()) return List.of();
        if (line.charAt(0) != '*') return List.of(line.trim().split("\\s+")); // inline command

        int count = parseInt(line.substring(1));
        if (count > MAX_ARGS) throw new ProtocolException("invalid multibulk length");
        List<String> args = new ArrayList<>(Math.clamp(count, 0, 16));
        for (int i = 0; i < count; i++) {
            String header = readLine();
            if (header == null) throw new EOFException();
            if (!header.startsWith("$")) {
                throw new ProtocolException("expected '$', got '" + (header.isEmpty() ? "" : header.charAt(0)) + "'");
            }
            int length = parseInt(header.substring(1));
            if (length < 0 || length > MAX_BULK) throw new ProtocolException("invalid bulk length");
            byte[] data = in.readNBytes(length);
            if (data.length < length) throw new EOFException();
            readLine(); // swallow the CRLF that terminates the bulk string
            args.add(new String(data, StandardCharsets.UTF_8));
        }
        return args;
    }

    private String readLine() throws IOException {
        var buffer = new ByteArrayOutputStream();
        int b;
        while ((b = in.read()) != -1 && b != '\n') {
            buffer.write(b);
            if (buffer.size() > MAX_LINE) throw new ProtocolException("too big inline request");
        }
        if (b == -1 && buffer.size() == 0) return null;
        String line = buffer.toString(StandardCharsets.UTF_8);
        return line.endsWith("\r") ? line.substring(0, line.length() - 1) : line;
    }

    private static int parseInt(String text) throws ProtocolException {
        try {
            return Integer.parseInt(text.trim());
        } catch (NumberFormatException e) {
            throw new ProtocolException("invalid number '" + text + "'");
        }
    }
}
