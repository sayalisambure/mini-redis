package miniredis;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * State for one client connection. Right now that is just the MULTI/EXEC transaction
 * queue; everything else is stateless and lives in {@link Commands}.
 */
final class Session {

    private final Commands commands;
    private final Store store;
    private List<List<String>> queued; // non-null while a MULTI block is open

    Session(Commands commands, Store store) {
        this.commands = commands;
        this.store = store;
    }

    Reply handle(List<String> args) {
        switch (args.get(0).toUpperCase(Locale.ROOT)) {
            case "MULTI" -> {
                if (queued != null) return Reply.err("MULTI calls can not be nested");
                queued = new ArrayList<>();
                return Reply.OK;
            }
            case "DISCARD" -> {
                if (queued == null) return Reply.err("DISCARD without MULTI");
                queued = null;
                return Reply.OK;
            }
            case "EXEC" -> {
                if (queued == null) return Reply.err("EXEC without MULTI");
                List<List<String>> batch = queued;
                queued = null;
                // One lock acquisition around the whole batch: nobody can interleave.
                return store.atomically(() -> new Reply.Arr(batch.stream().map(commands::execute).toList()));
            }
            default -> {
                if (queued == null) return commands.execute(args);
                queued.add(args);
                return new Reply.Simple("QUEUED");
            }
        }
    }
}
