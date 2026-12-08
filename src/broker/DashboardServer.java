package broker;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;

/**
 * Small web server (built into Java, no libraries) that serves the dashboard page
 * and a few JSON endpoints:
 *
 *   GET  /            the dashboard page (index.html)
 *   GET  /topics      active topics + subscriber counts
 *   POST /publish     topic, message
 *   POST /subscribe   topic     (dashboard follows a topic to show its messages)
 *   POST /unsubscribe topic
 *   GET  /feed        messages received on followed topics
 *   GET  /logs        recent broker log lines
 *
 * It only listens on localhost, and every action goes to the broker through a
 * real TCP socket (see DashboardBridge).
 */
public class DashboardServer {

    private static final int MAX_MESSAGE = 500;

    private interface Action {
        String run(Map<String, String> params) throws IOException;
    }

    private static class BadRequest extends RuntimeException {
        private static final long serialVersionUID = 1L;

        BadRequest(String message) {
            super(message);
        }
    }

    private final int httpPort;
    private final DashboardBridge bridge;                 // used for publish and LIST
    private final int brokerPort;
    private final Map<String, DashboardBridge> clients =   // each one is its own TCP connection
            new java.util.concurrent.ConcurrentSkipListMap<>(
                    java.util.Comparator.comparingInt((String n) -> n.length()).thenComparing(n -> n));

    private DashboardServer(int httpPort, int brokerPort) {
        this.httpPort = httpPort;
        this.brokerPort = brokerPort;
        this.bridge = new DashboardBridge("localhost", brokerPort);
    }

    public static void start(int httpPort, int brokerPort) throws IOException {
        new DashboardServer(httpPort, brokerPort).run();
    }

    private void run() throws IOException {
        HttpServer http = HttpServer.create(
                new InetSocketAddress(InetAddress.getLoopbackAddress(), httpPort), 0);

        http.createContext("/", this::handleIndex);
        http.createContext("/topics", ex -> api(ex, "GET", p -> topics()));
        http.createContext("/publish", ex -> api(ex, "POST", this::publish));
        http.createContext("/subscribe", ex -> api(ex, "POST", p -> follow(p, true)));
        http.createContext("/unsubscribe", ex -> api(ex, "POST", p -> follow(p, false)));
        http.createContext("/addclient", ex -> api(ex, "POST", p -> addClient()));
        http.createContext("/removeclient", ex -> api(ex, "POST", this::removeClient));
        http.createContext("/feed", ex -> api(ex, "GET", this::feed));
        http.createContext("/logs", ex -> api(ex, "GET", this::logs));

        http.setExecutor(Executors.newFixedThreadPool(4, r -> {
            Thread t = new Thread(r, "dashboard-http");
            t.setDaemon(true);
            return t;
        }));
        http.start();
        BrokerLogger.log("Dashboard running at http://localhost:" + httpPort);
    }

    // ---- page ------------------------------------------------------------------------------

    private void handleIndex(HttpExchange ex) throws IOException {
        String path = ex.getRequestURI().getPath();
        if (!path.equals("/") && !path.equals("/index.html")) {
            send(ex, 404, "text/plain; charset=utf-8", "Not found".getBytes(StandardCharsets.UTF_8));
            return;
        }
        if (!hostAllowed(ex)) {
            send(ex, 403, "text/plain; charset=utf-8", "Forbidden".getBytes(StandardCharsets.UTF_8));
            return;
        }
        byte[] page = loadIndex();
        if (page == null) {
            String msg = "index.html not found. Keep index.html in the same folder as DashboardServer.java "
                    + "(src/broker) and refresh the project.";
            send(ex, 500, "text/plain; charset=utf-8", msg.getBytes(StandardCharsets.UTF_8));
            return;
        }
        send(ex, 200, "text/html; charset=utf-8", page);
    }

    private byte[] loadIndex() throws IOException {
        try (InputStream in = DashboardServer.class.getResourceAsStream("index.html")) {
            if (in != null) {
                return in.readAllBytes();
            }
        }
        for (String candidate : new String[]{"src/broker/index.html", "index.html", "web/index.html"}) {
            Path path = Path.of(candidate);
            if (Files.exists(path)) {
                return Files.readAllBytes(path);
            }
        }
        return null;
    }

    // ---- JSON endpoints ----------------------------------------------------------------------

    private void api(HttpExchange ex, String method, Action action) throws IOException {
        int status;
        String body;
        try {
            if (!hostAllowed(ex)) {
                status = 403;
                body = error("Forbidden host");
            } else if (!ex.getRequestMethod().equals(method)) {
                status = 405;
                body = error("Use " + method);
            } else if (method.equals("POST") && ex.getRequestHeaders().getFirst("X-Dashboard") == null) {
                status = 403;                                    // blocks form posts from other websites
                body = error("Missing X-Dashboard header");
            } else {
                body = action.run(parseParams(ex));
                status = 200;
            }
        } catch (BadRequest e) {
            status = 400;
            body = error(e.getMessage());
        } catch (IOException e) {
            status = 502;
            body = error("Cannot reach broker: " + e.getMessage());
        } catch (RuntimeException e) {
            status = 500;
            body = error("Internal error");
        }
        send(ex, status, "application/json; charset=utf-8", body.getBytes(StandardCharsets.UTF_8));
    }

    private String topics() throws IOException {
        List<DashboardBridge.TopicInfo> topics = bridge.topics();
        StringBuilder sb = new StringBuilder("{\"ok\":true,\"topics\":[");
        for (int i = 0; i < topics.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append("{\"name\":\"").append(esc(topics.get(i).name()))
                    .append("\",\"subscribers\":").append(topics.get(i).subscribers()).append('}');
        }
        sb.append("],\"clients\":[");
        int n = 0;
        for (Map.Entry<String, DashboardBridge> c : clients.entrySet()) {
            if (n++ > 0) {
                sb.append(',');
            }
            sb.append("{\"name\":\"").append(esc(c.getKey())).append("\",\"following\":[");
            List<String> following = c.getValue().following();
            for (int i = 0; i < following.size(); i++) {
                if (i > 0) {
                    sb.append(',');
                }
                sb.append('"').append(esc(following.get(i))).append('"');
            }
            sb.append("]}");
        }
        return sb.append("]}").toString();
    }

    private String addClient() throws IOException {
        DashboardBridge client = new DashboardBridge("localhost", brokerPort);
        client.open();
        clients.put(client.name(), client);
        return reply("OK: added " + client.name());
    }

    private String removeClient(Map<String, String> params) {
        DashboardBridge client = clients.remove(params.getOrDefault("client", ""));
        if (client != null) {
            client.close();
        }
        return reply("OK: removed");
    }

    private DashboardBridge requireClient(Map<String, String> params) {
        DashboardBridge client = clients.get(params.getOrDefault("client", ""));
        if (client == null) {
            throw new BadRequest("Unknown client");
        }
        return client;
    }

    private String publish(Map<String, String> params) throws IOException {
        String topic = requireTopic(params);
        String message = params.getOrDefault("message", "").replaceAll("[\\r\\n]+", " ").trim();
        if (message.isEmpty()) {
            throw new BadRequest("Message is empty");
        }
        if (message.length() > MAX_MESSAGE) {
            throw new BadRequest("Message too long (max " + MAX_MESSAGE + " characters)");
        }
        return reply(bridge.publish(topic, message));
    }

    private String follow(Map<String, String> params, boolean subscribe) throws IOException {
        String topic = requireTopic(params);
        DashboardBridge client = requireClient(params);
        return reply(subscribe ? client.subscribe(topic) : client.unsubscribe(topic));
    }

    private String feed(Map<String, String> params) {
        DashboardBridge.FeedPage page = requireClient(params).feedSince(parseLong(params.get("since")));
        StringBuilder sb = new StringBuilder("{\"ok\":true,\"latest\":").append(page.latest()).append(",\"items\":[");
        for (int i = 0; i < page.items().size(); i++) {
            DashboardBridge.FeedItem item = page.items().get(i);
            if (i > 0) {
                sb.append(',');
            }
            sb.append("{\"id\":").append(item.id())
                    .append(",\"time\":\"").append(esc(item.time()))
                    .append("\",\"topic\":\"").append(esc(item.topic()))
                    .append("\",\"text\":\"").append(esc(item.text())).append("\"}");
        }
        return sb.append("]}").toString();
    }

    private String logs(Map<String, String> params) {
        long since = parseLong(params.get("since"));
        List<BrokerLogger.Entry> entries = BrokerLogger.since(since);
        long latest = entries.isEmpty() ? Math.min(since, BrokerLogger.latestId())
                : entries.get(entries.size() - 1).id();
        StringBuilder sb = new StringBuilder("{\"ok\":true,\"latest\":").append(latest).append(",\"lines\":[");
        for (int i = 0; i < entries.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append("{\"id\":").append(entries.get(i).id())
                    .append(",\"text\":\"").append(esc(entries.get(i).text())).append("\"}");
        }
        return sb.append("]}").toString();
    }

    // ---- helpers -------------------------------------------------------------------------------

    private String reply(String brokerReply) {
        return "{\"ok\":" + brokerReply.startsWith("OK") + ",\"reply\":\"" + esc(brokerReply) + "\"}";
    }

    private static String error(String message) {
        return "{\"ok\":false,\"reply\":\"" + esc(message) + "\"}";
    }

    private String requireTopic(Map<String, String> params) {
        String topic = params.getOrDefault("topic", "").trim().toLowerCase();
        if (!topic.matches("[a-z0-9_.-]{1,30}")) {
            throw new BadRequest("Invalid topic. Use letters, digits, _ . - (max 30 characters)");
        }
        return topic;
    }

    private static long parseLong(String value) {
        try {
            return value == null ? 0 : Long.parseLong(value);
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    /** Only accept requests addressed to localhost (protects against DNS-rebinding tricks). */
    private boolean hostAllowed(HttpExchange ex) {
        String host = ex.getRequestHeaders().getFirst("Host");
        return host != null && (host.equals("localhost:" + httpPort)
                || host.equals("127.0.0.1:" + httpPort) || host.equals("[::1]:" + httpPort));
    }

    private Map<String, String> parseParams(HttpExchange ex) throws IOException {
        Map<String, String> params = new HashMap<>();
        readPairs(ex.getRequestURI().getRawQuery(), params);
        if (ex.getRequestMethod().equals("POST")) {
            byte[] body = ex.getRequestBody().readNBytes(4096);
            readPairs(new String(body, StandardCharsets.UTF_8), params);
        }
        return params;
    }

    private static void readPairs(String text, Map<String, String> into) {
        if (text == null || text.isEmpty()) {
            return;
        }
        for (String pair : text.split("&")) {
            int eq = pair.indexOf('=');
            String key = eq < 0 ? pair : pair.substring(0, eq);
            String value = eq < 0 ? "" : pair.substring(eq + 1);
            into.put(URLDecoder.decode(key, StandardCharsets.UTF_8),
                    URLDecoder.decode(value, StandardCharsets.UTF_8));
        }
    }

    private static void send(HttpExchange ex, int status, String type, byte[] data) throws IOException {
        ex.getResponseHeaders().set("Content-Type", type);
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        ex.sendResponseHeaders(status, data.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(data);
        }
    }

    /** Escapes text so it can sit inside a JSON string. */
    private static String esc(String s) {
        StringBuilder sb = new StringBuilder();
        for (char c : s.toCharArray()) {
            switch (c) {
                case '"':
                    sb.append("\\\"");
                    break;
                case '\\':
                    sb.append("\\\\");
                    break;
                case '\n':
                    sb.append("\\n");
                    break;
                case '\r':
                    sb.append("\\r");
                    break;
                case '\t':
                    sb.append("\\t");
                    break;
                default:
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
            }
        }
        return sb.toString();
    }
}
