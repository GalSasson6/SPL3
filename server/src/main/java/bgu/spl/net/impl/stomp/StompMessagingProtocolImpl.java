package bgu.spl.net.impl.stomp;

import bgu.spl.net.api.StompMessagingProtocol;
import bgu.spl.net.impl.data.Database;
import bgu.spl.net.impl.data.LoginStatus;
import bgu.spl.net.srv.Connections;
import bgu.spl.net.srv.ConnectionsImpl;
import bgu.spl.net.srv.Subscription;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

public class StompMessagingProtocolImpl implements StompMessagingProtocol<String> {

    private int connectionId;
    private Connections<String> connections;
    private boolean shouldTerminate = false;
    private boolean isLoggedIn = false;
    private Map<String, String> activeSubscriptions = new HashMap<>(); // map { subId : topic }
    private static AtomicInteger messageIdCounter = new AtomicInteger(0);

    @Override
    public void start(int connectionId, Connections<String> connections) {
        this.connectionId = connectionId;
        this.connections = connections;
        this.shouldTerminate = false;
        this.isLoggedIn = false;
        System.out.println("**optional** Protocol start for connectionId=" + connectionId);
    }

    @Override
    public void process(String message) {
        System.out.println("**optional** Processing message for connectionId=" + connectionId);
        StompFrame frame = StompFrame.parse(message);
        String command = frame.getCommand();
        System.out.println("**optional** Parsed command=" + command);

        if (command.equals("CONNECT")) {
            String login = frame.getHeader("login");
            String passcode = frame.getHeader("passcode");
            System.out.println("**optional** CONNECT received login=" + login);
            performLogin(login, passcode);
        } else if (isLoggedIn) {
            switch (command) {
                case "DISCONNECT":
                    System.out.println("**optional** DISCONNECT received");
                    handleDisconnect(frame);
                    break;
                case "SUBSCRIBE":
                    System.out.println("**optional** SUBSCRIBE received");
                    handleSubscribe(frame);
                    break;
                case "UNSUBSCRIBE":
                    System.out.println("**optional** UNSUBSCRIBE received");
                    handleUnsubscribe(frame);
                    break;
                case "SEND":
                    System.out.println("**optional** SEND received");
                    handleSend(frame);
                    break;
                default:
                    // Unknown command - ignore or send error
                    System.out.println("**optional** Unknown command received=" + command);
                    break;
            }
        } else {
            // Client tried to send a command before logging in
            System.out.println("**optional** Command received before login: " + command);
            sendError("Not logged in", "You must log in first.");
            // Optional: disconnect here if strict
        }
    }

    @Override
    public boolean shouldTerminate() {
        return shouldTerminate;
    }

    private void performLogin(String login, String passcode) {
        System.out.println("**optional** Performing login for connectionId=" + connectionId + " login=" + login);
        // Calls the Database. If user exists, Database MUST verify password.
        LoginStatus status = Database.getInstance().login(connectionId, login, passcode);
        System.out.println("**optional** Login status for connectionId=" + connectionId + ": " + status);

        if (status == LoginStatus.LOGGED_IN_SUCCESSFULLY || status == LoginStatus.ADDED_NEW_USER) {
            String response = "CONNECTED\n" +
                              "version:1.2\n" +
                              "\n" +
                              "\u0000";
            connections.send(connectionId, response);
            this.isLoggedIn = true;
            System.out.println("**optional** Login success for connectionId=" + connectionId);
        } else {
            String errorMsg = "Login failed";
            if (status == LoginStatus.WRONG_PASSWORD) errorMsg = "Wrong password";
            else if (status == LoginStatus.ALREADY_LOGGED_IN) errorMsg = "User already logged in";
            else if (status == LoginStatus.CLIENT_ALREADY_CONNECTED) errorMsg = "The client is already logged in";

            System.out.println("**optional** Login failed for connectionId=" + connectionId + " reason=" + errorMsg);
            sendError("Login failed", errorMsg);
            connections.disconnect(connectionId);
            shouldTerminate = true;
        }
    }

    private void handleDisconnect(StompFrame frame) {
        String receiptId = frame.getHeader("receipt");
        System.out.println("**optional** Handling disconnect for connectionId=" + connectionId + " receiptId=" + receiptId);
        Database.getInstance().logout(connectionId);
        
        if (receiptId != null) {
            String response = "RECEIPT\nreceipt-id:" + receiptId + "\n\n\u0000";
            connections.send(connectionId, response);
        }
        
        connections.disconnect(connectionId);
        shouldTerminate = true;
    }

    private void handleSubscribe(StompFrame frame) {
        String topic = frame.getHeader("destination");
        String id = frame.getHeader("id");
        String receiptId = frame.getHeader("receipt");
        System.out.println("**optional** Handling subscribe connectionId=" + connectionId + " topic=" + topic + " id=" + id + " receiptId=" + receiptId);

        if (topic == null || id == null) {
            System.out.println("**optional** Subscribe failed: missing headers topic=" + topic + " id=" + id);
            sendError("Malformed frame", "Missing destination or id header");
            return;
        }

        activeSubscriptions.put(id, topic);
        // Note: connections.subscribe is safe to call even if using non-integer ID in map, 
        // but Protocol interface expects int. Ensure client sends int-parseable ID if needed.
        try {
            int subId = Integer.parseInt(id);
            connections.subscribe(topic, connectionId, subId);
        } catch (NumberFormatException e) {
             System.out.println("**optional** Subscribe failed: invalid subscription id=" + id);
             sendError("Malformed frame", "Subscription ID must be an integer");
             return;
        }

        if (receiptId != null) {
            sendReceipt(receiptId);
        }
    }

    private void handleUnsubscribe(StompFrame frame) {
        String id = frame.getHeader("id");
        String receiptId = frame.getHeader("receipt");
        System.out.println("**optional** Handling unsubscribe connectionId=" + connectionId + " id=" + id + " receiptId=" + receiptId);

        if (id == null) {
            System.out.println("**optional** Unsubscribe failed: missing id header");
            sendError("Malformed frame", "Missing id header");
            return;
        }

        String topic = activeSubscriptions.remove(id);
        if (topic != null) {
            connections.unsubscribe(topic, connectionId);
            if (receiptId != null) {
                sendReceipt(receiptId);
            }
        } else {
            // Subscription not found - arguably an error or just ignore
            System.out.println("**optional** Unsubscribe skipped: no active subscription for id=" + id);
            if (receiptId != null) sendReceipt(receiptId);
        }
    }

    private void handleSend(StompFrame frame) {
        String destination = frame.getHeader("destination");
        String body = frame.getBody();
        String receiptId = frame.getHeader("receipt");
        System.out.println("**optional** Handling send connectionId=" + connectionId + " destination=" + destination + " receiptId=" + receiptId);

        if (destination == null) {
            System.out.println("**optional** Send failed: missing destination header");
            sendError("Malformed frame", "Missing destination header");
            return;
        }

        // 1. Verify user is subscribed to this topic
        if (!activeSubscriptions.containsValue(destination)) {
            System.out.println("**optional** Send denied: not subscribed to destination=" + destination);
            sendError("Access Denied", "User not subscribed to topic " + destination);
            return;
        }

        // 2. Track file upload if 'file' header exists
        String fileHeader = frame.getHeader("file");
        if (fileHeader != null) {
            String username = getUserFromBody(body);
            System.out.println("**optional** Tracking file upload username=" + username + " file=" + fileHeader + " destination=" + destination);
            Database.getInstance().trackFileUpload(username, fileHeader, destination);
        }

        // 3. Send message to all subscribers
        // We cast to ConnectionsImpl because the standard interface doesn't expose getSubscribers
        if (connections instanceof ConnectionsImpl) {
            ConcurrentLinkedQueue<Subscription> subscribers = ((ConnectionsImpl<String>) connections).getSubscribers(destination);
            
            if (subscribers != null) {
                int msgId = messageIdCounter.getAndIncrement();
                System.out.println("**optional** Broadcasting messageId=" + msgId + " to " + subscribers.size() + " subscribers on destination=" + destination);
                
                for (Subscription sub : subscribers) {
                    String messageFrame = "MESSAGE\n" +
                            "subscription:" + sub.getSubscriptionId() + "\n" +
                            "message-id:" + msgId + "\n" +
                            "destination:" + destination + "\n" +
                            "\n" +
                            body +
                            "\u0000";
                    
                    connections.send(sub.getConnectionId(), messageFrame);
                }
            } else {
                System.out.println("**optional** No subscribers found for destination=" + destination);
            }
        } else {
            System.out.println("**optional** Connections impl does not support subscriber listing for destination=" + destination);
        }

        if (receiptId != null) {
            sendReceipt(receiptId);
        }
    }

    private void sendError(String messageHeader, String description) {
        System.out.println("**optional** Sending ERROR to connectionId=" + connectionId + " message=" + messageHeader + " description=" + description);
        String response = "ERROR\n" +
                "message:" + messageHeader + "\n" +
                "\n" +
                description + "\n" +
                "\u0000";
        connections.send(connectionId, response);
    }

    private void sendReceipt(String receiptId) {
        System.out.println("**optional** Sending RECEIPT to connectionId=" + connectionId + " receiptId=" + receiptId);
        String response = "RECEIPT\n" +
                "receipt-id:" + receiptId + "\n" +
                "\n" +
                "\u0000";
        connections.send(connectionId, response);
    }

    private String getUserFromBody(String body) {
        if (body == null) return "no name";
        // Simple search for "user: <name>"
        String[] lines = body.split("\n");
        for (String line : lines) {
            if (line.trim().startsWith("user:")) {
                String[] parts = line.split(":", 2);
                if (parts.length > 1) return parts[1].trim();
            }
        }
        System.out.println("**optional** No user found in body, returning default");
        return "no name";
    }
}
