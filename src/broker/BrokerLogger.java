package broker;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

/**
 * Thread-safe logger. Every broker event is printed on the console,
 * appended to broker.log with a timestamp, and the most recent lines are
 * also kept in memory so the web dashboard can show them.
 */
public class BrokerLogger {

    /** One log line with an increasing id (the dashboard asks for "everything after id N"). */
    public record Entry(long id, String text) {
    }

    private static final DateTimeFormatter FORMAT = DateTimeFormatter.ofPattern("HH:mm:ss");
    private static final int MAX_RECENT = 300;

    private static final Deque<Entry> recent = new ArrayDeque<>();
    private static long nextId = 1;
    private static PrintWriter file;

    static {
        try {
            file = new PrintWriter(new FileWriter("broker.log", true), true);
        } catch (IOException e) {
            System.err.println("Warning: cannot open broker.log (" + e.getMessage() + ")");
        }
    }

    private BrokerLogger() {
    }

    public static synchronized void log(String message) {
        String line = "[" + LocalTime.now().format(FORMAT) + "] " + message;
        System.out.println(line);
        if (file != null) {
            file.println(line);
        }
        recent.addLast(new Entry(nextId++, line));
        if (recent.size() > MAX_RECENT) {
            recent.removeFirst();
        }
    }

    /** Returns the log lines newer than afterId. If afterId is from an older run, returns everything. */
    public static synchronized List<Entry> since(long afterId) {
        if (afterId > nextId - 1) {
            afterId = 0;
        }
        List<Entry> result = new ArrayList<>();
        for (Entry entry : recent) {
            if (entry.id() > afterId) {
                result.add(entry);
            }
        }
        return result;
    }

    public static synchronized long latestId() {
        return nextId - 1;
    }
}
