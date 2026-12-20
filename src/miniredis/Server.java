package miniredis;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * TCP front end. The accept loop hands every connection to its own virtual thread, so
 * plain blocking I/O scales to thousands of idle clients without any async plumbing.
 */
public final class Server implements AutoCloseable {

    private final ServerSocket listener;
    private final Store store;
    private final Commands commands;
    private final Set<Socket> clients = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService sweeper = Executors.newSingleThreadScheduledExecutor(task -> {
        Thread thread = new Thread(task, "expiry-sweeper");
        thread.setDaemon(true);
        return thread;
    });

    /** Pass port 0 to let the OS pick a free one (handy for tests). */
    public Server(int port, Store store) throws IOException {
        this.listener = new ServerSocket(port);
        this.store = store;
        this.commands = new Commands(store);
        sweeper.scheduleWithFixedDelay(store::purgeExpired, 1, 1, TimeUnit.SECONDS);
    }

    public int port() {
        return listener.getLocalPort();
    }

    /** Accepts connections until {@link #close()} is called. */
    public void run() {
        while (!listener.isClosed()) {
            try {
                Socket client = listener.accept();
                clients.add(client);
                Thread.ofVirtual().name("client-" + client.getPort()).start(() -> serve(client));
            } catch (IOException e) {
                if (!listener.isClosed()) System.err.println("accept failed: " + e.getMessage());
            }
        }
    }

    private void serve(Socket client) {
        try (client) {
            var out = new BufferedOutputStream(client.getOutputStream());
            try {
                converse(new RespParser(client.getInputStream()), out);
            } catch (RespParser.ProtocolException e) {
                RespWriter.write(out, Reply.err("Protocol error: " + e.getMessage()));
                out.flush();
            }
        } catch (IOException e) {
            // the client went away; nothing to do
        } finally {
            clients.remove(client);
        }
    }

    private void converse(RespParser in, BufferedOutputStream out) throws IOException {
        var session = new Session(commands, store);
        List<String> args;
        while ((args = in.readCommand()) != null) {
            if (args.isEmpty()) continue;
            if (args.get(0).equalsIgnoreCase("QUIT")) {
                RespWriter.write(out, Reply.OK);
                out.flush();
                return;
            }
            RespWriter.write(out, session.handle(args));
            // Pipelined requests get their replies in one batch; a lone request is flushed immediately.
            if (!in.hasBufferedInput()) out.flush();
        }
    }

    @Override
    public void close() {
        sweeper.shutdownNow();
        try {
            listener.close();
        } catch (IOException ignored) {
        }
        for (Socket client : clients) {
            try {
                client.close();
            } catch (IOException ignored) {
            }
        }
    }
}
