package client;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Automated test for the report: starts N subscribers on one topic, then one
 * publisher sends M messages. Every subscriber must receive all M messages.
 *
 * Usage: java client.StressTest [clients] [messages]     (default 20 clients, 5 messages)
 * The broker must already be running on localhost:5000.
 */
public class StressTest {

    private static final String HOST = "localhost";
    private static final int PORT = 5000;
    private static final String TOPIC = "loadtest";

    public static void main(String[] args) throws Exception {
        int clients = args.length > 0 ? Integer.parseInt(args[0]) : 20;
        int messages = args.length > 1 ? Integer.parseInt(args[1]) : 5;

        CountDownLatch subscribed = new CountDownLatch(clients);
        CountDownLatch finished = new CountDownLatch(clients);
        AtomicInteger totalReceived = new AtomicInteger();

        System.out.println("Starting " + clients + " subscribers...");
        for (int i = 1; i <= clients; i++) {
            Thread t = new Thread(() -> {
                try (Socket s = new Socket(HOST, PORT);
                     BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()));
                     PrintWriter out = new PrintWriter(s.getOutputStream(), true)) {
                    in.readLine();                      // greeting
                    out.println("SUBSCRIBE " + TOPIC);
                    in.readLine();                      // OK: subscribed
                    subscribed.countDown();

                    int got = 0;
                    String line;
                    while (got < messages && (line = in.readLine()) != null) {
                        if (line.startsWith("MESSAGE " + TOPIC)) {
                            got++;
                            totalReceived.incrementAndGet();
                        }
                    }
                    out.println("QUIT");
                } catch (Exception e) {
                    System.err.println("Subscriber error: " + e.getMessage());
                } finally {
                    finished.countDown();
                }
            });
            t.start();
        }

        if (!subscribed.await(15, TimeUnit.SECONDS)) {
            System.out.println("FAILED: not all subscribers connected in time.");
            return;
        }
        System.out.println("All subscribers ready. Publishing " + messages + " messages...");

        try (Socket s = new Socket(HOST, PORT);
             BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()));
             PrintWriter out = new PrintWriter(s.getOutputStream(), true)) {
            in.readLine();
            for (int j = 1; j <= messages; j++) {
                out.println("PUBLISH " + TOPIC + " test message " + j);
                System.out.println("Publisher: " + in.readLine());
            }
            out.println("QUIT");
        }

        finished.await(15, TimeUnit.SECONDS);

        int expected = clients * messages;
        System.out.println("-----------------------------------------");
        System.out.println("Messages received: " + totalReceived.get() + " / " + expected);
        System.out.println(totalReceived.get() == expected ? "RESULT: PASS" : "RESULT: FAIL");
    }
}
