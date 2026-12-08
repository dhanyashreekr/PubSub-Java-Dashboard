package client;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ConnectException;
import java.net.Socket;

/**
 * Interactive client. Run one copy per publisher/subscriber.
 * Type commands in the console: SUBSCRIBE, UNSUBSCRIBE, PUBLISH, LIST, HELP, QUIT.
 * A background thread prints messages from the broker as soon as they arrive.
 *
 * Usage: java client.BrokerClient [host] [port]     (default localhost 5000)
 */
public class BrokerClient {

    public static void main(String[] args) {
        String host = args.length > 0 ? args[0] : "localhost";
        int port = 5000;
        if (args.length > 1) {
            try {
                port = Integer.parseInt(args[1]);
            } catch (NumberFormatException e) {
                System.err.println("Invalid port '" + args[1] + "', using 5000");
            }
        }

        try (Socket socket = new Socket(host, port);
             BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
             PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
             BufferedReader console = new BufferedReader(new InputStreamReader(System.in))) {

            System.out.println("Connected to broker at " + host + ":" + port);

            Thread listener = new Thread(() -> listen(in), "broker-listener");
            listener.setDaemon(true);
            listener.start();

            String line;
            while ((line = console.readLine()) != null) {
                out.println(line);
                if (line.trim().equalsIgnoreCase("QUIT")) {
                    break;
                }
            }
            listener.join(1000);

        } catch (ConnectException e) {
            System.err.println("Could not connect to " + host + ":" + port
                    + ". Is the broker running?");
        } catch (IOException | InterruptedException e) {
            System.err.println("Client error: " + e.getMessage());
        }
    }

    /** Prints everything the broker sends. Exits the program if the broker closes the connection. */
    private static void listen(BufferedReader in) {
        try {
            String line;
            while ((line = in.readLine()) != null) {
                if (line.startsWith("MESSAGE ")) {
                    String[] parts = line.split(" ", 3);
                    System.out.println("[" + parts[1] + "] " + (parts.length > 2 ? parts[2] : ""));
                } else {
                    System.out.println(line);
                }
            }
        } catch (IOException e) {
            // connection closed
        }
        System.out.println("Disconnected from broker.");
        System.exit(0);
    }
}
