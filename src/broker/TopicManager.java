package broker;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Keeps the topic table: topic name -> set of subscribed clients.
 * All operations are thread-safe because many ClientHandler threads
 * use this object at the same time.
 */
public class TopicManager {

    private final Map<String, Set<ClientHandler>> topics = new ConcurrentHashMap<>();

    /** Adds the client to a topic. Returns false if it was already subscribed. */
    public boolean subscribe(String topic, ClientHandler client) {
        boolean[] added = {false};
        topics.compute(topic, (key, subscribers) -> {
            if (subscribers == null) {
                subscribers = ConcurrentHashMap.newKeySet();
            }
            added[0] = subscribers.add(client);
            return subscribers;
        });
        return added[0];
    }

    /** Removes the client from a topic. Returns false if it was not subscribed. */
    public boolean unsubscribe(String topic, ClientHandler client) {
        boolean[] removed = {false};
        topics.computeIfPresent(topic, (key, subscribers) -> {
            removed[0] = subscribers.remove(client);
            return subscribers.isEmpty() ? null : subscribers;
        });
        return removed[0];
    }

    /** Sends the message to every subscriber of the topic. Returns how many received it. */
    public int publish(String topic, String message) {
        Set<ClientHandler> subscribers = topics.get(topic);
        if (subscribers == null) {
            return 0;
        }
        int delivered = 0;
        for (ClientHandler subscriber : subscribers) {
            if (subscriber.send("MESSAGE " + topic + " " + message)) {
                delivered++;
            }
        }
        return delivered;
    }

    /** Removes a client from every topic (used when it disconnects). */
    public void removeClient(ClientHandler client) {
        for (String topic : topics.keySet()) {
            unsubscribe(topic, client);
        }
    }

    /** Human-readable list of active topics, e.g. "sports (2), tech (1)". */
    public String list() {
        if (topics.isEmpty()) {
            return "no active topics";
        }
        return topics.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .map(e -> e.getKey() + " (" + e.getValue().size() + ")")
                .collect(Collectors.joining(", "));
    }
}
