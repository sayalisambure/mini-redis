package miniredis;

import java.util.ArrayDeque;
import java.util.List;
import java.util.Locale;
import java.util.function.Predicate;

/** Turns a parsed command line into a {@link Reply} by running it against the {@link Store}. */
public final class Commands {

    private static final int UNLIMITED = Integer.MAX_VALUE;

    /** A mistake by the client (bad arity, bad option). Reported as an ERR reply, never as a crash. */
    private static final class BadRequest extends RuntimeException {
        private static final long serialVersionUID = 1L;

        BadRequest(String message) {
            super(message, null, false, false);
        }
    }

    private final Store store;

    public Commands(Store store) {
        this.store = store;
    }

    public Reply execute(List<String> args) {
        String name = args.get(0).toUpperCase(Locale.ROOT);
        try {
            return switch (name) {
                case "PING" -> {
                    arity(args, 1, 2);
                    yield args.size() == 1 ? new Reply.Simple("PONG") : new Reply.Bulk(args.get(1));
                }
                case "ECHO" -> {
                    arity(args, 2, 2);
                    yield new Reply.Bulk(args.get(1));
                }
                case "SET" -> set(args);
                case "GET" -> {
                    arity(args, 2, 2);
                    yield new Reply.Bulk(store.get(args.get(1)));
                }
                case "DEL" -> {
                    arity(args, 2, UNLIMITED);
                    yield new Reply.Int(count(args, store::delete));
                }
                case "EXISTS" -> {
                    arity(args, 2, UNLIMITED);
                    yield new Reply.Int(count(args, store::exists));
                }
                case "INCR" -> {
                    arity(args, 2, 2);
                    yield new Reply.Int(store.incrBy(args.get(1), 1));
                }
                case "DECR" -> {
                    arity(args, 2, 2);
                    yield new Reply.Int(store.incrBy(args.get(1), -1));
                }
                case "INCRBY" -> {
                    arity(args, 3, 3);
                    yield new Reply.Int(store.incrBy(args.get(1), Long.parseLong(args.get(2))));
                }
                case "DECRBY" -> {
                    arity(args, 3, 3);
                    yield new Reply.Int(store.incrBy(args.get(1), Math.negateExact(Long.parseLong(args.get(2)))));
                }
                case "EXPIRE" -> expire(args, 1000);
                case "PEXPIRE" -> expire(args, 1);
                case "TTL" -> ttl(args, true);
                case "PTTL" -> ttl(args, false);
                case "TYPE" -> {
                    arity(args, 2, 2);
                    yield new Reply.Simple(store.type(args.get(1)));
                }
                case "KEYS" -> {
                    arity(args, 2, 2);
                    yield bulks(store.keys(args.get(1)));
                }
                case "DBSIZE" -> {
                    arity(args, 1, 1);
                    yield new Reply.Int(store.size());
                }
                case "FLUSHALL" -> {
                    arity(args, 1, 1);
                    store.flush();
                    yield Reply.OK;
                }
                case "LPUSH" -> push(args, true);
                case "RPUSH" -> push(args, false);
                case "LPOP" -> pop(args, true);
                case "RPOP" -> pop(args, false);
                case "LLEN" -> {
                    arity(args, 2, 2);
                    yield new Reply.Int(store.length(args.get(1)));
                }
                case "LRANGE" -> {
                    arity(args, 4, 4);
                    yield bulks(store.range(args.get(1), Long.parseLong(args.get(2)), Long.parseLong(args.get(3))));
                }
                // redis-cli asks for command docs when it connects; an empty answer keeps it happy.
                case "COMMAND" -> new Reply.Arr(List.of());
                default -> Reply.err("unknown command '" + args.get(0) + "'");
            };
        } catch (BadRequest e) {
            return Reply.err(e.getMessage());
        } catch (Store.WrongTypeException e) {
            return new Reply.Err(e.getMessage());
        } catch (NumberFormatException | ArithmeticException e) {
            return Reply.err("value is not an integer or out of range");
        }
    }

    /** SET key value [EX seconds | PX millis] [NX | XX] */
    private Reply set(List<String> args) {
        arity(args, 3, 6);
        long expiresAt = Store.NO_EXPIRY;
        Store.SetMode mode = Store.SetMode.ALWAYS;

        var options = new ArrayDeque<>(args.subList(3, args.size()));
        while (!options.isEmpty()) {
            String option = options.poll().toUpperCase(Locale.ROOT);
            switch (option) {
                case "EX", "PX" -> {
                    String amount = options.poll();
                    if (amount == null) throw new BadRequest("syntax error");
                    long ttl = Math.multiplyExact(Long.parseLong(amount), option.equals("EX") ? 1000L : 1L);
                    if (ttl <= 0) throw new BadRequest("invalid expire time in 'set' command");
                    expiresAt = Math.addExact(store.now(), ttl);
                }
                case "NX" -> mode = Store.SetMode.ONLY_IF_ABSENT;
                case "XX" -> mode = Store.SetMode.ONLY_IF_PRESENT;
                default -> throw new BadRequest("syntax error");
            }
        }
        return store.set(args.get(1), args.get(2), expiresAt, mode) ? Reply.OK : Reply.NIL;
    }

    private Reply expire(List<String> args, long unitMillis) {
        arity(args, 3, 3);
        long ttl = Math.multiplyExact(Long.parseLong(args.get(2)), unitMillis);
        boolean applied = store.expireAt(args.get(1), Math.addExact(store.now(), ttl));
        return new Reply.Int(applied ? 1 : 0);
    }

    private Reply ttl(List<String> args, boolean seconds) {
        arity(args, 2, 2);
        long millis = store.ttlMillis(args.get(1));
        return new Reply.Int(millis < 0 || !seconds ? millis : (millis + 500) / 1000);
    }

    private Reply push(List<String> args, boolean left) {
        arity(args, 3, UNLIMITED);
        return new Reply.Int(store.push(args.get(1), left, args.subList(2, args.size())));
    }

    private Reply pop(List<String> args, boolean left) {
        arity(args, 2, 2);
        return new Reply.Bulk(store.pop(args.get(1), left));
    }

    // ---- helpers ---------------------------------------------------------------

    private static void arity(List<String> args, int min, int max) {
        if (args.size() < min || args.size() > max) {
            throw new BadRequest("wrong number of arguments for '" + args.get(0).toLowerCase(Locale.ROOT) + "' command");
        }
    }

    /** Applies the test to every argument after the command name and counts the hits. */
    private static long count(List<String> args, Predicate<String> test) {
        long hits = 0;
        for (String key : args.subList(1, args.size())) {
            if (test.test(key)) hits++;
        }
        return hits;
    }

    private static Reply bulks(List<String> items) {
        return new Reply.Arr(items.stream().<Reply>map(Reply.Bulk::new).toList());
    }
}
