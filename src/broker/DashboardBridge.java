package broker;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.Socket;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * The dashboard is just another client of the broker. This class opens a normal
 * TCP socket to the broker and speaks the same text protocol as BrokerClient
 * (SUBSCRIBE, PUBLISH, LIST ...). The web page never touches the broker directly.
 *
 * A reader thread receives everything the broker sends:
 *   - "MESSAGE topic text" lines go into the live feed
 *   - "OK: ..." / "ERROR: ..." lines are replies to the command we just sent
 */
public class DashboardBridge {

    public record FeedItem(long id, String time, String topic, String text) {
    }

    public record FeedPage(long latest, List<FeedItem> items) {
    }

    public record TopicInfo(String name, int subscribers) {
    }

    private static final int MAX_FEED = 200;
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss");

    private final String host;
    private final int port;

    private final BlockingQueue<String> replies = new LinkedBlockingQueue<>();
    private final Set<String> following = new ConcurrentSkipListSet<>();
    private final Deque<FeedItem> feed = new ArrayDeque<>();
    private long nextFeedId = 1;

    private volatile Socket socket;
    private PrintWriter out;
    private volatile boolean connected = false;

    private volatile String name = "Client";

    public String name() {
        return name;
    }

    /** Connects now (so the broker names this client). */
    public synchronized void open() throws IOException {
        ensureConnected();
    }

    /** Closes the socket; the broker then drops this client's subscriptions. */
    public synchronized void close() {
        disconnect();
    }

    public DashboardBridge(String host, int port) {
        this.host = host;
        this.port = port;
    }

    /** Opens the socket to the broker if it is not open yet (also used to reconnect). */
    private void ensureConnected() throws IOException {
        if (connected) {
            return;
        }
        Socket s = new Socket(host, port);                       // connect to the broker
        BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()));
        PrintWriter writer = new PrintWriter(
                new BufferedWriter(new OutputStreamWriter(s.getOutputStream())), true);
        socket = s;
        out = writer;
        replies.clear();
        connected = true;

        Thread reader = new Thread(() -> readLoop(s, in), "dashboard-reader");
        reader.setDaemon(true);
        reader.start();

        String greeting = awaitReply();                          // "OK: connected as Client-N. ..."
        java.util.regex.Matcher m = java.util.regex.Pattern.compile("Client-\\d+").matcher(greeting);
        if (m.find()) {
            name = m.group();
        }
        for (String topic : following) {                         // restore subscriptions after a reconnect
            writer.println("SUBSCRIBE " + topic);
            awaitReply();
        }
    }

    private void readLoop(Socket s, BufferedReader in) {
        try {
            String line;
            while ((line = in.readLine()) != null) {
                if (line.startsWith("MESSAGE ")) {
                    addFeedItem(line);
                } else {
                    replies.offer(line);
                }
            }
        } catch (IOException e) {
            // connection lost
        } finally {
            if (socket == s) {
                connected = false;
            }
            try {
                s.close();
            } catch (IOException ignored) {
                // nothing to do
            }
        }
    }

    private void addFeedItem(String line) {
        String[] parts = line.split(" ", 3);
        String topic = parts.length > 1 ? parts[1] : "?";
        String text = parts.length > 2 ? parts[2] : "";
        synchronized (feed) {
            feed.addLast(new FeedItem(nextFeedId++, LocalTime.now().format(TIME), topic, text));
            if (feed.size() > MAX_FEED) {
                feed.removeFirst();
            }
        }
    }

    private String awaitReply() throws IOException {
        try {
            String reply = replies.poll(3, TimeUnit.SECONDS);
            if (reply == null) {
                disconnect();
                throw new IOException("broker did not reply");
            }
            return reply;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted");
        }
    }

    private void disconnect() {
        connected = false;
        try {
            Socket s = socket;
            if (s != null) {
                s.close();
            }
        } catch (IOException ignored) {
            // nothing to do
        }
    }

    /** Sends one command line and returns the broker's single OK/ERROR reply line. */
    private synchronized String command(String line) throws IOException {
        ensureConnected();
        replies.clear();
        out.println(line);
        if (out.checkError()) {
            disconnect();
            throw new IOException("lost connection to broker");
        }
        return awaitReply();
    }

    // ---- operations used by the HTTP side -------------------------------------------------

    public List<TopicInfo> topics() throws IOException {
        String reply = command("LIST");
        String prefix = "OK: topics: ";
        List<TopicInfo> result = new ArrayList<>();
        if (!reply.startsWith(prefix)) {
            return result;
        }
        String body = reply.substring(prefix.length());
        if (body.equals("no active topics")) {
            return result;
        }
        for (String item : body.split(", ")) {                   // e.g. "sports (2)"
            int open = item.lastIndexOf(" (");
            if (open > 0 && item.endsWith(")")) {
                try {
                    int count = Integer.parseInt(item.substring(open + 2, item.length() - 1));
                    result.add(new TopicInfo(item.substring(0, open), count));
                } catch (NumberFormatException ignored) {
                    // skip malformed entry
                }
            }
        }
        return result;
    }

    public String publish(String topic, String message) throws IOException {
        return command("PUBLISH " + topic + " " + message);
    }

    public String subscribe(String topic) throws IOException {
        String reply = command("SUBSCRIBE " + topic);
        if (reply.startsWith("OK") || reply.contains("already subscribed")) {
            following.add(topic);
        }
        return reply;
    }

    public String unsubscribe(String topic) throws IOException {
        String reply = command("UNSUBSCRIBE " + topic);
        following.remove(topic);
        return reply;
    }

    public List<String> following() {
        return new ArrayList<>(following);
    }

    /** Feed items newer than afterId (everything, if afterId is from an older run). */
    public FeedPage feedSince(long afterId) {
        synchronized (feed) {
            if (afterId > nextFeedId - 1) {
                afterId = 0;
            }
            List<FeedItem> items = new ArrayList<>();
            for (FeedItem item : feed) {
                if (item.id() > afterId) {
                    items.add(item);
                }
            }
            long latest = items.isEmpty() ? Math.min(afterId, nextFeedId - 1) : items.get(items.size() - 1).id();
            return new FeedPage(latest, items);
        }
    }
}
