# MiniRedis

A Redis-compatible in-memory database server in about 750 lines of plain Java 21 (comments included), with **zero dependencies**.
It speaks the real Redis wire protocol (RESP), so `redis-cli`, `nc`, and client libraries such as
redis-py all work against it unchanged.

## Run it

Needs JDK 21+.

```bash
javac -d out src/miniredis/*.java
java -cp out miniredis.Main            # listens on 6379, or: ... miniredis.Main 7000
```

Then, in another terminal:

```bash
redis-cli -p 6379                      # or:  nc localhost 6379
> SET greeting "hello" EX 30
OK
> GET greeting
"hello"
> INCR visits
(integer) 1
> RPUSH jobs a b c
(integer) 3
> LRANGE jobs 0 -1
1) "a"  2) "b"  3) "c"
> MULTI
> INCR visits
> TTL greeting
> EXEC
```

Run the tests (unit tests with a fake clock, plus end-to-end tests over real sockets):

```bash
javac -d out src/miniredis/*.java test/miniredis/SelfTest.java
java -cp out miniredis.SelfTest
```

## What's supported

| Area | Commands |
|---|---|
| Connection | `PING` `ECHO` `QUIT` |
| Strings | `SET` (`EX` `PX` `NX` `XX`) `GET` `INCR` `DECR` `INCRBY` `DECRBY` |
| Keys | `DEL` `EXISTS` `TYPE` `KEYS` (`*` and `?` globs) `DBSIZE` `FLUSHALL` |
| Expiry | `EXPIRE` `PEXPIRE` `TTL` `PTTL` |
| Lists | `LPUSH` `RPUSH` `LPOP` `RPOP` `LLEN` `LRANGE` |
| Transactions | `MULTI` `EXEC` `DISCARD` |

## How it works

```
 client ──TCP──▶ Server ──▶ virtual thread per connection
                              │  RespParser   bytes → command
                              │  Session      MULTI/EXEC state (per connection)
                              │  Commands     command → Reply
                              ▼  RespWriter   Reply → bytes
                            Store             data + expiry (one lock)
                              ▲
                  expiry-sweeper thread (every 1s)
```

| File | Job |
|---|---|
| `Server.java` | Accept loop; one **virtual thread** per client, so blocking I/O stays simple and cheap. Replies to pipelined requests are flushed in one batch. |
| `RespParser.java` / `RespWriter.java` | The wire protocol. Handles RESP arrays *and* inline commands, enforces size limits, and counts bulk lengths in bytes so Unicode is safe. |
| `Reply.java` | A **sealed interface of records**. The writer's `switch` is exhaustive, so adding a reply type without handling it will not compile. |
| `Commands.java` | Command dispatch and argument validation. Client mistakes become `ERR` replies and never exceptions that escape. |
| `Session.java` | Per-connection state: the `MULTI` queue. |
| `Store.java` | The database. Sealed `Value` type (text or list), lazy plus active key expiry, injectable clock. |

### Design decisions worth talking about

- **Concurrent I/O, serialized commands.** Real Redis executes commands on one thread, which makes each one
  atomic. Here every `Store` method takes the same monitor, which gives the same guarantee without
  fine-grained locking. The test suite fires 50 clients x 100 `INCR`s at one key and checks that no updates
  are lost.
- **Transactions come almost free.** The monitor is reentrant, so `EXEC` just holds it around the whole
  queued batch. No other client can interleave.
- **Expiry is lazy and active.** A key past its deadline is deleted the moment anything touches it, and a
  daemon thread sweeps the rest once a second.
- **Testable time.** `Store` takes a `LongSupplier` clock, so expiry tests move time forward instantly
  instead of sleeping.

### Measured

On the dev sandbox: 3,000 simultaneous connections held open with the server still answering, and about
63k pipelined `SET`/s from a single Python client. That number is limited by the client, not the server.

### Known differences from real Redis

Only RESP2 (no `HELLO 3`), no persistence, no `WATCH`, and a command that is invalid inside `MULTI` reports
its error at `EXEC` time rather than aborting the transaction.

## Ideas to extend it

1. **Persistence:** append every write command to a file and replay it on startup (Redis's AOF).
2. **Pub/Sub:** `SUBSCRIBE` / `PUBLISH` with a per-channel set of client writers.
3. **More types:** hashes (`HSET` / `HGET`) and sets (`SADD` / `SMEMBERS`), which fit the sealed `Value` type.
4. **Blocking pops:** `BLPOP`, a good use of virtual threads.
