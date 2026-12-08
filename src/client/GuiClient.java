package client;

import javax.swing.BorderFactory;
import javax.swing.DefaultListModel;
import javax.swing.JButton;
import javax.swing.JComponent;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JList;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.JTextField;
import javax.swing.JTextPane;
import javax.swing.ListSelectionModel;
import javax.swing.SwingUtilities;
import javax.swing.Timer;
import javax.swing.UIManager;
import javax.swing.text.BadLocationException;
import javax.swing.text.Style;
import javax.swing.text.StyleConstants;
import javax.swing.text.StyledDocument;
import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.Dimension;
import java.awt.FlowLayout;
import java.awt.Font;
import java.awt.GridLayout;
import java.awt.event.WindowAdapter;
import java.awt.event.WindowEvent;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;

/**
 * Graphical client for the Pub/Sub broker (Java Swing).
 * Uses the same TCP text protocol as BrokerClient, so the broker needs no changes.
 *
 * Socket calls used here:
 *   new Socket(host, port)   -> connect()
 *   out.println(...)         -> send()
 *   in.readLine()            -> recv()
 *   socket.close()           -> close()
 *
 * Usage: run this class (Run As -> Java Application). Run it several times for several clients.
 */
public class GuiClient extends JFrame {

    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss");
    private static final Color DARK_BLUE = new Color(0x1F3A5F);
    private static final String OK_SUBSCRIBED = "OK: subscribed to ";
    private static final String OK_UNSUBSCRIBED = "OK: unsubscribed from ";

    // connection bar
    private final JTextField hostField = new JTextField("localhost", 12);
    private final JTextField portField = new JTextField("5000", 5);
    private final JButton connectButton = new JButton("Connect");
    private final JLabel statusLabel = new JLabel("● Disconnected");

    // subscription panel
    private final JTextField topicField = new JTextField();
    private final JButton subscribeButton = new JButton("Subscribe");
    private final JButton unsubscribeButton = new JButton("Unsubscribe");
    private final JButton listButton = new JButton("List topics");
    private final DefaultListModel<String> subscribedModel = new DefaultListModel<>();
    private final JList<String> subscribedList = new JList<>(subscribedModel);

    // live feed
    private final JTextPane feed = new JTextPane();
    private final JButton clearButton = new JButton("Clear");

    // publish panel
    private final JTextField pubTopicField = new JTextField(12);
    private final JTextField pubMessageField = new JTextField();
    private final JButton publishButton = new JButton("Publish");

    private final JComponent[] connectedOnly = {
            topicField, subscribeButton, unsubscribeButton, listButton,
            pubTopicField, pubMessageField, publishButton
    };

    // network state
    private Socket socket;
    private PrintWriter out;
    private volatile boolean connected = false;

    public GuiClient() {
        super("Pub/Sub Message Broker - Client");
        setDefaultCloseOperation(EXIT_ON_CLOSE);
        setSize(860, 560);
        setMinimumSize(new Dimension(720, 460));
        setLocationRelativeTo(null);

        initStyles();
        buildLayout();
        wireActions();
        setConnectedState(false);
        appendLine("Welcome! Enter the broker address and click Connect.", "system");
    }

    // ------------------------------------------------------------------ UI

    private void buildLayout() {
        // header: title + status
        JPanel header = new JPanel(new BorderLayout());
        header.setBackground(DARK_BLUE);
        header.setBorder(BorderFactory.createEmptyBorder(12, 16, 12, 16));
        JLabel title = new JLabel("Publish / Subscribe Message Broker");
        title.setForeground(Color.WHITE);
        title.setFont(title.getFont().deriveFont(Font.BOLD, 18f));
        statusLabel.setFont(statusLabel.getFont().deriveFont(Font.BOLD, 13f));
        header.add(title, BorderLayout.WEST);
        header.add(statusLabel, BorderLayout.EAST);

        // connection bar
        JPanel connection = new JPanel(new FlowLayout(FlowLayout.LEFT, 8, 8));
        connection.add(new JLabel("Broker host:"));
        connection.add(hostField);
        connection.add(new JLabel("Port:"));
        connection.add(portField);
        connection.add(connectButton);

        JPanel north = new JPanel(new BorderLayout());
        north.add(header, BorderLayout.NORTH);
        north.add(connection, BorderLayout.SOUTH);

        // left: subscriptions
        JPanel controls = new JPanel(new GridLayout(0, 1, 6, 6));
        controls.add(new JLabel("Topic name"));
        controls.add(topicField);
        controls.add(subscribeButton);
        controls.add(unsubscribeButton);
        controls.add(listButton);

        subscribedList.setSelectionMode(ListSelectionModel.SINGLE_SELECTION);
        JScrollPane listScroll = new JScrollPane(subscribedList);
        listScroll.setBorder(BorderFactory.createTitledBorder("My subscriptions"));

        JPanel west = new JPanel(new BorderLayout(0, 10));
        west.setBorder(BorderFactory.createEmptyBorder(8, 8, 8, 4));
        west.setPreferredSize(new Dimension(240, 0));
        west.add(controls, BorderLayout.NORTH);
        west.add(listScroll, BorderLayout.CENTER);

        // centre: live messages
        feed.setEditable(false);
        feed.setFont(new Font(Font.MONOSPACED, Font.PLAIN, 13));
        JScrollPane feedScroll = new JScrollPane(feed);
        JPanel feedPanel = new JPanel(new BorderLayout(0, 4));
        feedPanel.setBorder(BorderFactory.createCompoundBorder(
                BorderFactory.createEmptyBorder(8, 4, 8, 8),
                BorderFactory.createTitledBorder("Live messages")));
        feedPanel.add(feedScroll, BorderLayout.CENTER);
        JPanel clearRow = new JPanel(new FlowLayout(FlowLayout.RIGHT, 4, 2));
        clearRow.add(clearButton);
        feedPanel.add(clearRow, BorderLayout.SOUTH);

        // bottom: publish
        JPanel publish = new JPanel(new BorderLayout(8, 0));
        publish.setBorder(BorderFactory.createCompoundBorder(
                BorderFactory.createEmptyBorder(0, 8, 8, 8),
                BorderFactory.createTitledBorder("Publish a message")));
        JPanel topicBox = new JPanel(new BorderLayout(4, 0));
        topicBox.add(new JLabel(" Topic:"), BorderLayout.WEST);
        topicBox.add(pubTopicField, BorderLayout.CENTER);
        JPanel messageBox = new JPanel(new BorderLayout(4, 0));
        messageBox.add(new JLabel("Message:"), BorderLayout.WEST);
        messageBox.add(pubMessageField, BorderLayout.CENTER);
        publish.add(topicBox, BorderLayout.WEST);
        publish.add(messageBox, BorderLayout.CENTER);
        publish.add(publishButton, BorderLayout.EAST);

        getContentPane().setLayout(new BorderLayout());
        getContentPane().add(north, BorderLayout.NORTH);
        getContentPane().add(west, BorderLayout.WEST);
        getContentPane().add(feedPanel, BorderLayout.CENTER);
        getContentPane().add(publish, BorderLayout.SOUTH);
    }

    private void initStyles() {
        addStyle("message", new Color(0x0B5394), true);   // received messages
        addStyle("ok", new Color(0x2E7D32), false);       // OK replies
        addStyle("error", new Color(0xC62828), true);     // ERROR replies
        addStyle("system", new Color(0x757575), false);   // local info
    }

    private void addStyle(String name, Color color, boolean bold) {
        Style s = feed.addStyle(name, null);
        StyleConstants.setForeground(s, color);
        StyleConstants.setBold(s, bold);
    }

    private void wireActions() {
        connectButton.addActionListener(e -> {
            if (connected) {
                disconnect();
            } else {
                connect();
            }
        });

        subscribeButton.addActionListener(e -> subscribe());
        topicField.addActionListener(e -> subscribe());
        unsubscribeButton.addActionListener(e -> unsubscribe());
        listButton.addActionListener(e -> sendCommand("LIST"));
        publishButton.addActionListener(e -> publish());
        pubMessageField.addActionListener(e -> publish());
        clearButton.addActionListener(e -> feed.setText(""));

        subscribedList.addListSelectionListener(e -> {
            String selected = subscribedList.getSelectedValue();
            if (!e.getValueIsAdjusting() && selected != null) {
                topicField.setText(selected);
                pubTopicField.setText(selected);
            }
        });

        addWindowListener(new WindowAdapter() {
            @Override
            public void windowClosing(WindowEvent e) {
                if (connected && out != null) {
                    out.println("QUIT");
                }
            }
        });
    }

    private void setConnectedState(boolean on) {
        connectButton.setText(on ? "Disconnect" : "Connect");
        connectButton.setEnabled(true);
        hostField.setEnabled(!on);
        portField.setEnabled(!on);
        for (JComponent c : connectedOnly) {
            c.setEnabled(on);
        }
        statusLabel.setText(on ? "● Connected" : "● Disconnected");
        statusLabel.setForeground(on ? new Color(0x7CFC9A) : new Color(0xFF8A80));
        if (!on) {
            subscribedModel.clear();
        }
    }

    // ------------------------------------------------------------ commands

    private void subscribe() {
        String topic = topicField.getText().trim();
        if (topic.isEmpty()) {
            appendLine("Enter a topic name first.", "error");
            return;
        }
        sendCommand("SUBSCRIBE " + topic);
    }

    private void unsubscribe() {
        String topic = topicField.getText().trim();
        if (topic.isEmpty()) {
            appendLine("Enter or select a topic first.", "error");
            return;
        }
        sendCommand("UNSUBSCRIBE " + topic);
    }

    private void publish() {
        String topic = pubTopicField.getText().trim();
        String message = pubMessageField.getText().trim();
        if (topic.isEmpty() || message.isEmpty()) {
            appendLine("Enter both a topic and a message to publish.", "error");
            return;
        }
        sendCommand("PUBLISH " + topic + " " + message);
        pubMessageField.setText("");
        pubMessageField.requestFocusInWindow();
    }

    private void sendCommand(String command) {
        if (!connected || out == null) {
            appendLine("Not connected to the broker.", "error");
            return;
        }
        out.println(command);                       // send()
    }

    // ------------------------------------------------------------- network

    private int parsePort() {
        try {
            return Integer.parseInt(portField.getText().trim());
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    private void connect() {
        final String host = hostField.getText().trim();
        final int port = parsePort();
        if (host.isEmpty() || port < 1 || port > 65535) {
            appendLine("Enter a valid host and port (1-65535).", "error");
            return;
        }
        connectButton.setEnabled(false);
        appendLine("Connecting to " + host + ":" + port + " ...", "system");

        new Thread(() -> {
            try {
                Socket s = new Socket(host, port);   // connect()
                PrintWriter writer = new PrintWriter(s.getOutputStream(), true);
                BufferedReader reader = new BufferedReader(new InputStreamReader(s.getInputStream()));
                socket = s;
                out = writer;
                connected = true;
                SwingUtilities.invokeLater(() -> setConnectedState(true));
                listen(reader);
            } catch (IOException e) {
                SwingUtilities.invokeLater(() -> {
                    appendLine("Could not connect to " + host + ":" + port
                            + ". Is the broker running?", "error");
                    connectButton.setEnabled(true);
                });
            }
        }, "gui-connect").start();
    }

    /** Reads every line the broker sends (recv()) until the connection closes. */
    private void listen(BufferedReader in) {
        try {
            String line;
            while ((line = in.readLine()) != null) {
                handleLine(line);
            }
        } catch (IOException e) {
            // connection closed
        } finally {
            connected = false;
            closeQuietly();
            SwingUtilities.invokeLater(() -> {
                setConnectedState(false);
                appendLine("Disconnected from broker.", "system");
            });
        }
    }

    private void handleLine(String line) {
        if (line.startsWith("MESSAGE ")) {
            String[] parts = line.split(" ", 3);
            String text = parts.length > 2 ? parts[2] : "";
            appendLine("[" + LocalTime.now().format(TIME) + "] (" + parts[1] + ")  " + text, "message");
        } else if (line.startsWith("ERROR")) {
            appendLine(line, "error");
        } else {
            if (line.startsWith(OK_SUBSCRIBED)) {
                addTopic(line.substring(OK_SUBSCRIBED.length()).trim());
            } else if (line.startsWith(OK_UNSUBSCRIBED)) {
                removeTopic(line.substring(OK_UNSUBSCRIBED.length()).trim());
            }
            appendLine(line, "ok");
        }
    }

    private void disconnect() {
        if (!connected || out == null) {
            return;
        }
        out.println("QUIT");
        Timer fallback = new Timer(500, e -> closeQuietly());   // in case the broker does not close
        fallback.setRepeats(false);
        fallback.start();
    }

    private void closeQuietly() {
        try {
            if (socket != null) {
                socket.close();                      // close()
            }
        } catch (IOException ignored) {
            // nothing more to do
        }
    }

    // ------------------------------------------------------------- helpers

    private void addTopic(String topic) {
        SwingUtilities.invokeLater(() -> {
            if (!subscribedModel.contains(topic)) {
                subscribedModel.addElement(topic);
            }
        });
    }

    private void removeTopic(String topic) {
        SwingUtilities.invokeLater(() -> subscribedModel.removeElement(topic));
    }

    private void appendLine(String text, String styleName) {
        SwingUtilities.invokeLater(() -> {
            StyledDocument doc = feed.getStyledDocument();
            try {
                doc.insertString(doc.getLength(), text + "\n", feed.getStyle(styleName));
            } catch (BadLocationException ignored) {
                // cannot happen: inserting at the end
            }
            feed.setCaretPosition(doc.getLength());
        });
    }

    public static void main(String[] args) {
        try {
            for (UIManager.LookAndFeelInfo info : UIManager.getInstalledLookAndFeels()) {
                if ("Nimbus".equals(info.getName())) {
                    UIManager.setLookAndFeel(info.getClassName());
                    break;
                }
            }
        } catch (Exception ignored) {
            // fall back to the default look and feel
        }
        SwingUtilities.invokeLater(() -> new GuiClient().setVisible(true));
    }
}
