package miniredis;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * The in-memory database: strings and lists, each with an optional expiry time.
 *
 * <p><b>Concurrency model.</b> Network I/O is fully concurrent (one virtual thread per
 * client) but every operation on the data runs under this object's monitor. That is
 * the same trade-off real Redis makes by executing commands on a single thread: each
 * command is atomic, so INCR, LPUSH, KEYS and friends can never observe half-finished
 * work, and there is no need for fine-grained locking.
 *
 * <p><b>Expiry.</b> Keys expire lazily (an expired key is deleted the moment anything
 * touches it) and actively (a background sweeper calls {@link #purgeExpired()}).
 *
 * <p>The clock is injectable, so tests can move time forward without sleeping.
 */
public final class Store {

    public static final long NO_EXPIRY = -1;

    public enum SetMode { ALWAYS, ONLY_IF_ABSENT, ONLY_IF_PRESENT }

    public static final class WrongTypeException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public WrongTypeException() {
            super("WRONGTYPE Operation against a key holding the wrong kind of value", null, false, false);
        }
    }

    private sealed interface Value {
        record Text(String text) implements Value {}
        record Items(ArrayDeque<String> items) implements Value {}
    }

    private record Entry(Value value, long expiresAt) {
        boolean isExpired(long now) {
            return expiresAt != NO_EXPIRY && expiresAt <= now;
        }
    }

    private final Map<String, Entry> data = new HashMap<>();
    private final LongSupplier clock;

    public Store() {
        this(System::currentTimeMillis);
    }

    public Store(LongSupplier clock) {
        this.clock = clock;
    }

    public long now() {
        return clock.getAsLong();
    }

    /**
     * Runs {@code action} while holding the store's lock. Every operation here uses the same
     * reentrant monitor, so a batch of them inside this call is atomic (this is how EXEC works).
     */
    public synchronized <T> T atomically(Supplier<T> action) {
        return action.get();
    }

    // ---- strings ---------------------------------------------------------------

    public synchronized String get(String key) {
        Entry entry = live(key);
        return entry == null ? null : text(entry);
    }

    /** Stores a string. Returns false when the NX/XX condition prevented the write. */
    public synchronized boolean set(String key, String value, long expiresAt, SetMode mode) {
        boolean present = live(key) != null;
        if (mode == SetMode.ONLY_IF_ABSENT && present) return false;
        if (mode == SetMode.ONLY_IF_PRESENT && !present) return false;
        data.put(key, new Entry(new Value.Text(value), expiresAt));
        return true;
    }

    /**
     * Adds {@code delta} to the integer stored at {@code key} (a missing key counts as 0).
     *
     * @throws NumberFormatException if the stored value is not an integer
     * @throws ArithmeticException   on 64-bit overflow
     */
    public synchronized long incrBy(String key, long delta) {
        Entry entry = live(key);
        long current = entry == null ? 0 : Long.parseLong(text(entry));
        long expiresAt = entry == null ? NO_EXPIRY : entry.expiresAt(); // INCR keeps the TTL
        long next = Math.addExact(current, delta);
        data.put(key, new Entry(new Value.Text(Long.toString(next)), expiresAt));
        return next;
    }

    // ---- lists -----------------------------------------------------------------

    /** Pushes values one by one onto the head or tail, so LPUSH k a b c yields c b a. */
    public synchronized long push(String key, boolean left, List<String> values) {
        Entry entry = live(key);
        ArrayDeque<String> items;
        if (entry == null) {
            items = new ArrayDeque<>();
            data.put(key, new Entry(new Value.Items(items), NO_EXPIRY));
        } else {
            items = items(entry);
        }
        for (String value : values) {
            if (left) items.addFirst(value); else items.addLast(value);
        }
        return items.size();
    }

    public synchronized String pop(String key, boolean left) {
        Entry entry = live(key);
        if (entry == null) return null;
        ArrayDeque<String> items = items(entry);
        String value = left ? items.pollFirst() : items.pollLast();
        if (items.isEmpty()) data.remove(key); // Redis never keeps empty lists around
        return value;
    }

    public synchronized long length(String key) {
        Entry entry = live(key);
        return entry == null ? 0 : items(entry).size();
    }

    /** Inclusive range with Redis semantics: negative indexes count from the end. */
    public synchronized List<String> range(String key, long start, long stop) {
        Entry entry = live(key);
        if (entry == null) return List.of();
        List<String> all = new ArrayList<>(items(entry));
        long size = all.size();
        long from = Math.max(start < 0 ? size + start : start, 0);
        long to = Math.min(stop < 0 ? size + stop : stop, size - 1);
        return from > to ? List.of() : all.subList((int) from, (int) to + 1);
    }

    // ---- keys ------------------------------------------------------------------

    public synchronized boolean delete(String key) {
        return live(key) != null && data.remove(key) != null;
    }

    public synchronized boolean exists(String key) {
        return live(key) != null;
    }

    public synchronized String type(String key) {
        Entry entry = live(key);
        if (entry == null) return "none";
        return entry.value() instanceof Value.Text ? "string" : "list";
    }

    /** Sets an absolute expiry time. A time in the past deletes the key. */
    public synchronized boolean expireAt(String key, long expiresAt) {
        Entry entry = live(key);
        if (entry == null) return false;
        if (expiresAt <= now()) {
            data.remove(key);
        } else {
            data.put(key, new Entry(entry.value(), expiresAt));
        }
        return true;
    }

    /** Milliseconds to live; -1 if the key never expires, -2 if it does not exist. */
    public synchronized long ttlMillis(String key) {
        Entry entry = live(key);
        if (entry == null) return -2;
        return entry.expiresAt() == NO_EXPIRY ? -1 : entry.expiresAt() - now();
    }

    /** Keys matching a glob pattern ({@code *} and {@code ?}), sorted for stable output. */
    public synchronized List<String> keys(String glob) {
        purgeExpired();
        Pattern pattern = compileGlob(glob);
        return data.keySet().stream().filter(k -> pattern.matcher(k).matches()).sorted().toList();
    }

    public synchronized int size() {
        purgeExpired();
        return data.size();
    }

    public synchronized void flush() {
        data.clear();
    }

    /** Active expiry, called periodically by the server. Returns how many keys were removed. */
    public synchronized int purgeExpired() {
        long now = now();
        int before = data.size();
        data.values().removeIf(entry -> entry.isExpired(now));
        return before - data.size();
    }

    // ---- helpers ---------------------------------------------------------------

    /** Looks a key up, deleting it first if its time has run out (lazy expiry). */
    private Entry live(String key) {
        Entry entry = data.get(key);
        if (entry != null && entry.isExpired(now())) {
            data.remove(key);
            return null;
        }
        return entry;
    }

    private static String text(Entry entry) {
        if (entry.value() instanceof Value.Text t) return t.text();
        throw new WrongTypeException();
    }

    private static ArrayDeque<String> items(Entry entry) {
        if (entry.value() instanceof Value.Items i) return i.items();
        throw new WrongTypeException();
    }

    private static Pattern compileGlob(String glob) {
        var regex = new StringBuilder();
        for (char c : glob.toCharArray()) {
            switch (c) {
                case '*' -> regex.append(".*");
                case '?' -> regex.append('.');
                default -> regex.append(Pattern.quote(String.valueOf(c)));
            }
        }
        return Pattern.compile(regex.toString(), Pattern.DOTALL);
    }
}
