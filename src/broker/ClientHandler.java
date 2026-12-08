package broker;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.Socket;

/**
 * One ClientHandler runs in its own thread for every connected client.
 * It reads text commands from the socket and carries them out.
 *
 * Protocol (one command per line):
 *   SUBSCRIBE   topic
 *   UNSUBSCRIBE topic
 *   PUBLISH     topic message text...
 *   LIST
 *   HELP
 *   QUIT
 */
public class ClientHandler implements Runnable {

    private static final int MAX_LINE_LENGTH = 1000;

    private final Socket socket;
    private final TopicManager topics;
    private final String name;
    private final PrintWriter out;
    private volatile boolean connected = true;

    public ClientHandler(Socket socket, TopicManager topics, int id) throws IOException {
        this.socket = socket;
        this.topics = topics;
        this.name = "Client-" + id;
        this.out = new PrintWriter(
                new BufferedWriter(new OutputStreamWriter(socket.getOutputStream())), true);
    }

    public String getName() {
        return name;
    }

    /**
     * Sends one line to this client. Synchronized because several publisher
     * threads may deliver messages to the same subscriber at once.
     * Returns false if the client is gone.
     */
    public synchronized boolean send(String line) {
        if (!connected) {
            return false;
        }
        out.println(line);
        if (out.checkError()) {
            connected = false;
            closeSocket();
            return false;
        }
        return true;
    }

    @Override
    public void run() {
        try (BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()))) {
            send("OK: connected as " + name + ". Type HELP for commands.");
            String line;
            while ((line = in.readLine()) != null) {
                line = line.trim();
                if (line.isEmpty()) {
                    continue;
                }
                if (line.length() > MAX_LINE_LENGTH) {
                    send("ERROR: message too long (max " + MAX_LINE_LENGTH + " characters)");
                    continue;
                }
                if (!handleCommand(line)) {
                    break;
                }
            }
        } catch (IOException e) {
            BrokerLogger.log(name + " connection error: " + e.getMessage());
        } finally {
            disconnect();
        }
    }

    /** Returns false when the client asked to quit. */
    private boolean handleCommand(String line) {
        String[] parts = line.split("\\s+", 3);
        String command = parts[0].toUpperCase();

        switch (command) {
            case "SUBSCRIBE": {
                String topic = parts.length == 2 ? readTopic(parts) : null;
                if (topic == null) {
                    send("ERROR: usage SUBSCRIBE <topic>");
                    break;
                }
                if (topics.subscribe(topic, this)) {
                    BrokerLogger.log(name + " SUBSCRIBED to '" + topic + "'");
                    send("OK: subscribed to " + topic);
                } else {
                    send("ERROR: already subscribed to " + topic);
                }
                break;
            }
            case "UNSUBSCRIBE": {
                String topic = parts.length == 2 ? readTopic(parts) : null;
                if (topic == null) {
                    send("ERROR: usage UNSUBSCRIBE <topic>");
                    break;
                }
                if (topics.unsubscribe(topic, this)) {
                    BrokerLogger.log(name + " UNSUBSCRIBED from '" + topic + "'");
                    send("OK: unsubscribed from " + topic);
                } else {
                    send("ERROR: not subscribed to " + topic);
                }
                break;
            }
            case "PUBLISH": {
                String topic = readTopic(parts);
                if (topic == null || parts.length < 3 || parts[2].trim().isEmpty()) {
                    send("ERROR: usage PUBLISH <topic> <message>");
                    break;
                }
                String message = parts[2].trim();
                int delivered = topics.publish(topic, message);
                BrokerLogger.log(name + " PUBLISHED to '" + topic + "': " + message);
                BrokerLogger.log("Delivered to " + delivered + " subscriber(s)");
                send("OK: delivered to " + delivered + " subscriber(s)");
                break;
            }
            case "LIST":
                send("OK: topics: " + topics.list());
                break;
            case "HELP":
                send("OK: commands: SUBSCRIBE <topic> | UNSUBSCRIBE <topic> | "
                        + "PUBLISH <topic> <message> | LIST | QUIT");
                break;
            case "QUIT":
                send("OK: bye");
                return false;
            default:
                send("ERROR: unknown command '" + parts[0] + "'. Type HELP.");
        }
        return true;
    }

    /** Returns a valid lower-case topic name, or null if missing/invalid. */
    private String readTopic(String[] parts) {
        if (parts.length < 2) {
            return null;
        }
        String topic = parts[1].toLowerCase();
        return topic.matches("[a-z0-9_.-]{1,30}") ? topic : null;
    }

    private void disconnect() {
        connected = false;
        topics.removeClient(this);
        closeSocket();
        BrokerLogger.log(name + " disconnected");
    }

    private void closeSocket() {
        try {
            socket.close();
        } catch (IOException ignored) {
            // nothing more to do
        }
    }
}
