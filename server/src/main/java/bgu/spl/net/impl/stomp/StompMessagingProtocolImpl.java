package bgu.spl.net.impl.stomp;

import java.util.HashMap;
import java.util.Map;

import bgu.spl.net.api.StompMessagingProtocol;
import bgu.spl.net.impl.data.Database;
import bgu.spl.net.impl.data.LoginStatus;
import bgu.spl.net.srv.Connections;
//. Added this import so we can cast to ConnectionsImpl and access the subscriber list
import bgu.spl.net.srv.ConnectionsImpl; //. Keep import for casting to access getSubscribers
import bgu.spl.net.srv.Subscription; //. Use top-level Subscription class instead of nested class

public class StompMessagingProtocolImpl<T> implements StompMessagingProtocol<T> {

    private int connectionId;
    private Connections<T> connections;
    private boolean shouldTerminate = false;
    private boolean isLoggedIn = false; 
    private Map<String, String> activeSubscriptions = new HashMap<>();
    private static java.util.concurrent.atomic.AtomicInteger messageid = new java.util.concurrent.atomic.AtomicInteger(0);

    @Override
    public void start(int connectionId, Connections<T> connections) {
        this.connectionId = connectionId;
        this.connections = connections;
        this.shouldTerminate = false;
    }

    @Override
    public void process(T message) {
        StompFrame frame = StompFrame.parse((String) message);
        String command = frame.getCommand();
        String login = frame.getHeader("login");
        String passcode = frame.getHeader("passcode");

        if (command.equals("CONNECT")) {
            performLogin(login, passcode); 
        }
        else if (isLoggedIn) { 
            if (command.equals("DISCONNECT")) {
                String receiptId = frame.getHeader("receipt");
                Database.getInstance().logout(connectionId);
                String response = "RECEIPT\nreceipt-id:" + receiptId + "\n\n\u0000";
                connections.send(connectionId, (T) response);
                connections.disconnect(connectionId);
                terminate();
            }
            else if (command.equals("SUBSCRIBE")) {
                handleSubscribe(frame);
            }
            else if (command.equals("UNSUBSCRIBE")) {
                handleunsubscribe(frame);
            }
            else if (command.equals("SEND")) {
                handleSends(frame);
            }
        } 
        else {
            connections.send(connectionId, (T) createErrorFrame("Not logged in"));
        }
    }    

    @Override
    public boolean shouldTerminate() {
        return shouldTerminate;
    }

    protected void terminate() {
        shouldTerminate = true;
    }

    protected int getConnectionId() {
        return connectionId;
    }

    protected Connections<T> getConnections() {
        return connections;
    }

    private boolean performLogin(String login, String passcode) {
        LoginStatus status = Database.getInstance().login(connectionId, login, passcode);

        if (status == LoginStatus.LOGGED_IN_SUCCESSFULLY || status == LoginStatus.ADDED_NEW_USER) {
            String response = "CONNECTED\n" +
                              "version:1.2\n" +
                              "\n" +
                              "\u0000";
            connections.send(connectionId, (T) response);
            this.isLoggedIn = true;
            return true;
        } else {
            String errorMsg = "Login failed";
            if (status == LoginStatus.WRONG_PASSWORD) {
                errorMsg = "Wrong password";
            } else if (status == LoginStatus.ALREADY_LOGGED_IN) {
                errorMsg = "User already logged in";
            } else if (status == LoginStatus.CLIENT_ALREADY_CONNECTED) {
                errorMsg = "The client is already logged in";
            }

            String response = "ERROR\n" +
                              "message:" + errorMsg + "\n" +
                              "\n" +
                              "\u0000";
            connections.send(connectionId, (T) response);
            connections.disconnect(connectionId);
            terminate();
            this.isLoggedIn = false;
            return false;
        }
    }
    
    private void handleSubscribe(StompFrame frame) {
        String topic = frame.getHeader("destination");
        String ID = frame.getHeader("id");
        String receiptId = frame.getHeader("receipt");

        if (topic == null || ID == null) {
            String error = "ERROR\n" + "message:Malformed frame\n" + "\n" + "\u0000";
            connections.send(connectionId, (T) error);
            return;
        }

        activeSubscriptions.put(ID, topic);
        
        //. FIX: Parse ID to integer and pass it to the updated subscribe method
        //. This ensures ConnectionsImpl knows WHICH subscription ID belongs to this user/topic
        int subId = Integer.parseInt(ID);
        connections.subscribe(topic, connectionId, subId);

        if (receiptId != null) {
            String response = "RECEIPT\n" + "receipt-id:" + receiptId + "\n" + "\n" + "\u0000";
            connections.send(connectionId, (T) response);
        }
    }

    private void handleunsubscribe(StompFrame frame) {
        String id = frame.getHeader("id");
        String receiptId = frame.getHeader("receipt");
        if (id == null) {
            String error = "ERROR\n" +
                           "message:Malformed frame\n" +
                           "\n" +
                           "Missing id header\u0000";
            connections.send(connectionId, (T) error);
            return;
        }
        String topic = activeSubscriptions.get(id);
        if (topic != null) {
            connections.unsubscribe(topic, connectionId);
            activeSubscriptions.remove(id);
            String response = "RECEIPT\n" + "receipt-id:" + receiptId + "\n" + "\n" + "\u0000";
            connections.send(connectionId, (T) response);
        }
    }

    private void handleSends(StompFrame frame) {
        String destination = frame.getHeader("destination");
        String body = frame.getBody();
        String receiptId = frame.getHeader("receipt");

        if (destination == null) {
            connections.send(connectionId, (T) createErrorFrame("Missing destination"));
            return;
        }
        if (!activeSubscriptions.containsValue(destination)) {
            connections.send(connectionId, (T) createErrorFrame("User not subscribed to topic " + destination));
            return;
        }
        
        //. FIX: Logic to broadcast unique messages to each subscriber
        //. We removed the generic 'connections.send(destination, msg)' because it cannot handle unique IDs.
        
        //. 1. Cast to ConnectionsImpl to access the subscriber list
        //. (We cast because 'getSubscribers' is not in the generic Connections interface)
        if (connections instanceof ConnectionsImpl) {
            var subscribers = ((ConnectionsImpl<T>) connections).getSubscribers(destination);
            
            if (subscribers != null) {
                int messageId = messageid.getAndIncrement();
                
                //. 2. Iterate manually over every subscriber
                for (Subscription sub : subscribers) { //. Iterate using top-level Subscription class
                    
                    //. 3. Build a UNIQUE message for this specific subscriber using their subscriptionId
                    String messageFrame = "MESSAGE\n" +
                                          "subscription:" + sub.getSubscriptionId() + "\n" + //. <--- Unique ID here
                                          "message-id:" + messageId + "\n" +
                                          "destination:" + destination + "\n" +
                                          "\n" +
                                          body + 
                                          "\u0000";
                    
                    //. 4. Send directly to the specific client
                    connections.send(sub.getConnectionId(), (T) messageFrame);
                }
            }
        }

        if (receiptId != null) {
            String response = "RECEIPT\n" +
                              "receipt-id:" + receiptId + "\n" +
                              "\n" +
                              "\u0000";
            connections.send(connectionId, (T) response); 
        }
    }

    private String getauthorid(String topic) {
        for (Map.Entry<String, String> entry : activeSubscriptions.entrySet()) {
            if (entry.getValue().equals(topic)) {
                return entry.getKey();
            }
        }
        return "0"; 
    }

    private String createErrorFrame(String msg) { 
        return "ERROR\nmessage:" + msg + "\n\n" + msg + "\u0000"; 
    }
}
