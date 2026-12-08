package broker;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Entry point of the broker (the server side).
 * Accepts TCP connections and hands each one to a ClientHandler thread.
 *
 * Also starts the web dashboard (see DashboardServer) on http://localhost:8080
 *
 * Usage: java broker.BrokerServer [brokerPort] [dashboardPort]     (defaults 5000 and 8080)
 */
public class BrokerServer {

    public static final int DEFAULT_PORT = 5000;
    public static final int DEFAULT_DASHBOARD_PORT = 8080;

    public static void main(String[] args) {
        int port = DEFAULT_PORT;
        if (args.length > 0) {
            try {
                port = Integer.parseInt(args[0]);
            } catch (NumberFormatException e) {
                System.err.println("Invalid port '" + args[0] + "', using " + DEFAULT_PORT);
            }
        }

        int dashboardPort = DEFAULT_DASHBOARD_PORT;
        if (args.length > 1) {
            try {
                dashboardPort = Integer.parseInt(args[1]);
            } catch (NumberFormatException e) {
                System.err.println("Invalid dashboard port '" + args[1] + "', using " + DEFAULT_DASHBOARD_PORT);
            }
        }

        TopicManager topics = new TopicManager();
        ExecutorService pool = Executors.newCachedThreadPool();
        AtomicInteger clientCounter = new AtomicInteger(0);

        try (ServerSocket server = new ServerSocket(port)) {
            BrokerLogger.log("=== Pub/Sub Message Broker started on port " + port + " ===");

            try {
                DashboardServer.start(dashboardPort, port);
            } catch (IOException e) {
                BrokerLogger.log("Dashboard not started: " + e.getMessage());
            }

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                BrokerLogger.log("=== Broker shutting down ===");
                pool.shutdownNow();
            }));

            while (true) {
                Socket socket = server.accept();
                try {
                    ClientHandler handler =
                            new ClientHandler(socket, topics, clientCounter.incrementAndGet());
                    BrokerLogger.log(handler.getName() + " connected ("
                            + socket.getInetAddress().getHostAddress() + ")");
                    pool.execute(handler);
                } catch (IOException e) {
                    BrokerLogger.log("Could not start handler: " + e.getMessage());
                    socket.close();
                }
            }
        } catch (IOException e) {
            BrokerLogger.log("Server error: " + e.getMessage());
        }
    }
}
