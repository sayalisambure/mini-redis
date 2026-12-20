package miniredis;

import java.io.IOException;

public final class Main {

    public static void main(String[] args) throws IOException {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 6379;

        Server server = new Server(port, new Store());
        Runtime.getRuntime().addShutdownHook(new Thread(server::close));

        System.out.printf("""
                MiniRedis is up on port %d  (Java %s, virtual threads)
                Try:  redis-cli -p %d     or     nc localhost %d
                Ctrl+C to stop.
                %n""", server.port(), Runtime.version().feature(), server.port(), server.port());
        server.run();
    }
}
