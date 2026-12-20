package miniredis;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/** Dependency-free tests: unit tests for the Store, then end-to-end tests over real sockets. */
public final class SelfTest {

    private static int checks = 0;
    private static int failures = 0;

    public static void main(String[] args) throws Exception {
        storeTests();
        serverTests();
        System.out.printf("%n%d checks, %d failed%n", checks, failures);
        if (failures > 0) System.exit(1);
    }

    // ---- unit tests, with a fake clock so expiry needs no sleeping --------------

    private static void storeTests() {
        System.out.println("Store");
        var now = new AtomicLong(1_000);
        var store = new Store(now::get);

        store.set("a", "1", Store.NO_EXPIRY, Store.SetMode.ALWAYS);
        check("get", "1", store.get("a"));
        check("NX refuses existing key", false, store.set("a", "2", Store.NO_EXPIRY, Store.SetMode.ONLY_IF_ABSENT));
        check("XX refuses missing key", false, store.set("zz", "2", Store.NO_EXPIRY, Store.SetMode.ONLY_IF_PRESENT));

        store.set("t", "x", now.get() + 500, Store.SetMode.ALWAYS);
        check("ttl counts down", 500L, store.ttlMillis("t"));
        now.addAndGet(499);
        check("alive 1ms before deadline", "x", store.get("t"));
        now.addAndGet(1);
        check("expired at deadline", null, store.get("t"));
        check("ttl of missing key", -2L, store.ttlMillis("t"));

        check("incr creates key", 1L, store.incrBy("n", 1));
        check("incrBy", 11L, store.incrBy("n", 10));
        store.set("big", Long.toString(Long.MAX_VALUE), Store.NO_EXPIRY, Store.SetMode.ALWAYS);
        checkThrows("overflow detected", ArithmeticException.class, () -> store.incrBy("big", 1));
        store.set("txt", "abc", Store.NO_EXPIRY, Store.SetMode.ALWAYS);
        checkThrows("non-integer rejected", NumberFormatException.class, () -> store.incrBy("txt", 1));

        check("LPUSH order", 3L, store.push("l", true, List.of("a", "b", "c")));
        check("range all", List.of("c", "b", "a"), store.range("l", 0, -1));
        check("range negative", List.of("b", "a"), store.range("l", -2, -1));
        check("range out of bounds", List.of("c", "b", "a"), store.range("l", -100, 100));
        check("range empty", List.of(), store.range("l", 5, 9));
        check("RPOP", "a", store.pop("l", false));
        check("LPOP", "c", store.pop("l", true));
        store.pop("l", true);
        check("empty list disappears", "none", store.type("l"));

        store.push("list", false, List.of("v"));
        checkThrows("GET on a list", Store.WrongTypeException.class, () -> store.get("list"));
        checkThrows("LPUSH on a string", Store.WrongTypeException.class, () -> store.push("a", true, List.of("v")));

        store.set("user:1", "x", Store.NO_EXPIRY, Store.SetMode.ALWAYS);
        store.set("user:22", "x", Store.NO_EXPIRY, Store.SetMode.ALWAYS);
        check("glob *", List.of("user:1", "user:22"), store.keys("user:*"));
        check("glob ?", List.of("user:1"), store.keys("user:?"));
        check("glob escapes regex chars", List.of(), store.keys("user.1"));

        store.set("e1", "x", now.get() + 10, Store.SetMode.ALWAYS);
        store.set("e2", "x", now.get() + 10, Store.SetMode.ALWAYS);
        now.addAndGet(10);
        check("sweeper removes expired keys", 2, store.purgeExpired());
    }

    // ---- end-to-end tests ---------------------------------------------------------

    private static void serverTests() throws Exception {
        System.out.println("Server (real sockets)");
        try (var server = new Server(0, new Store())) {
            Thread.ofPlatform().daemon().start(server::run);
            int port = server.port();

            try (var c = new Client(port)) {
                check("PING", "PONG", c.send("PING"));
                check("PING msg", "hi", c.send("PING", "hi"));
                check("SET", "OK", c.send("SET", "name", "claude"));
                check("GET", "claude", c.send("GET", "name"));
                check("GET missing", "(nil)", c.send("GET", "nope"));
                check("unicode round-trip", "héllo ☕ 世界", roundTrip(c, "héllo ☕ 世界"));
                check("SET NX blocked", "(nil)", c.send("SET", "name", "other", "NX"));
                check("EXISTS counts keys", "1", c.send("EXISTS", "name", "nope"));
                check("INCR", "1", c.send("INCR", "visits"));
                check("INCRBY", "6", c.send("INCRBY", "visits", "5"));
                check("INCR on text", "(error) ERR value is not an integer or out of range", c.send("INCR", "name"));
                check("RPUSH", "3", c.send("RPUSH", "q", "a", "b", "c"));
                check("LRANGE", "[a, b, c]", c.send("LRANGE", "q", "0", "-1"));
                check("WRONGTYPE", "(error) WRONGTYPE Operation against a key holding the wrong kind of value", c.send("GET", "q"));
                check("unknown command", "(error) ERR unknown command 'BOGUS'", c.send("BOGUS"));
                check("arity", "(error) ERR wrong number of arguments for 'get' command", c.send("GET"));
                check("KEYS", "[héllo, name, q, visits]", c.send("KEYS", "*"));
                check("TTL none", "-1", c.send("TTL", "name"));
                check("EXPIRE", "1", c.send("EXPIRE", "name", "100"));
                check("TTL", "100", c.send("TTL", "name"));
                check("SET PX", "OK", c.send("SET", "short", "lived", "PX", "60"));
                Thread.sleep(150);
                check("key expired in real time", "(nil)", c.send("GET", "short"));
                check("DEL", "1", c.send("DEL", "name"));
                check("DBSIZE", "3", c.send("DBSIZE"));
            }

            try (var c = new Client(port)) {
                c.write("SET", "p", "1");
                c.write("INCR", "p");
                c.write("GET", "p");
                check("pipelining 1", "OK", c.read());
                check("pipelining 2", "2", c.read());
                check("pipelining 3", "2", c.read());
            }

            try (var c = new Client(port)) {
                check("MULTI", "OK", c.send("MULTI"));
                check("queued 1", "QUEUED", c.send("SET", "tx", "10"));
                check("queued 2", "QUEUED", c.send("INCRBY", "tx", "5"));
                check("queued 3", "QUEUED", c.send("GET", "tx"));
                check("EXEC runs them in order", "[OK, 15, 15]", c.send("EXEC"));
                check("EXEC without MULTI", "(error) ERR EXEC without MULTI", c.send("EXEC"));
                c.send("MULTI");
                c.send("SET", "tx", "discarded");
                check("DISCARD", "OK", c.send("DISCARD"));
                check("DISCARD drops the queue", "15", c.send("GET", "tx"));
            }

            try (var c = new Client(port)) {
                c.raw("PING\r\n");
                check("inline command (nc/telnet style)", "PONG", c.read());
                c.raw("*1\r\nnot-a-bulk-string\r\n");
                check("protocol error is reported", true, c.read().startsWith("(error) ERR Protocol error"));
                try (var quitter = new Client(port)) {
                    check("QUIT", "OK", quitter.send("QUIT"));
                }
            }

            int clients = 50, perClient = 100;
            var threads = new ArrayList<Thread>();
            for (int i = 0; i < clients; i++) {
                threads.add(Thread.ofVirtual().start(() -> {
                    try (var c = new Client(port)) {
                        for (int j = 0; j < perClient; j++) c.send("INCR", "hits");
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                }));
            }
            for (Thread t : threads) t.join();
            try (var c = new Client(port)) {
                check(clients + " clients x " + perClient + " INCR, no lost updates",
                        String.valueOf(clients * perClient), c.send("GET", "hits"));
            }
        }
    }

    private static String roundTrip(Client c, String text) throws IOException {
        c.send("SET", "héllo", text);
        return c.send("GET", "héllo");
    }

    /** Minimal RESP client: encodes commands and renders replies the way redis-cli would. */
    private static final class Client implements AutoCloseable {
        private final Socket socket;
        private final BufferedReader in;
        private final OutputStream out;

        Client(int port) throws IOException {
            socket = new Socket("127.0.0.1", port);
            in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            out = socket.getOutputStream();
        }

        void raw(String text) throws IOException {
            out.write(text.getBytes(StandardCharsets.UTF_8));
            out.flush();
        }

        void write(String... args) throws IOException {
            var sb = new StringBuilder("*").append(args.length).append("\r\n");
            for (String arg : args) {
                sb.append('$').append(arg.getBytes(StandardCharsets.UTF_8).length).append("\r\n").append(arg).append("\r\n");
            }
            raw(sb.toString());
        }

        String send(String... args) throws IOException {
            write(args);
            return read();
        }

        String read() throws IOException {
            String line = in.readLine();
            String rest = line.substring(1);
            return switch (line.charAt(0)) {
                case '+', ':' -> rest;
                case '-' -> "(error) " + rest;
                case '$' -> Integer.parseInt(rest) < 0 ? "(nil)" : in.readLine();
                case '*' -> {
                    var items = new ArrayList<String>();
                    for (int i = Integer.parseInt(rest); i > 0; i--) items.add(read());
                    yield items.toString();
                }
                default -> throw new IOException("bad reply: " + line);
            };
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }

    // ---- tiny assertion helpers -----------------------------------------------------

    private static void check(String name, Object expected, Object actual) {
        checks++;
        if (Objects.equals(expected, actual)) {
            System.out.println("  ok    " + name);
        } else {
            failures++;
            System.out.println("  FAIL  " + name + "\n          expected: " + expected + "\n          actual:   " + actual);
        }
    }

    private static void checkThrows(String name, Class<? extends Throwable> type, Runnable action) {
        checks++;
        try {
            action.run();
            failures++;
            System.out.println("  FAIL  " + name + " (nothing thrown)");
        } catch (Throwable t) {
            if (type.isInstance(t)) {
                System.out.println("  ok    " + name);
            } else {
                failures++;
                System.out.println("  FAIL  " + name + " (threw " + t + ")");
            }
        }
    }
}
