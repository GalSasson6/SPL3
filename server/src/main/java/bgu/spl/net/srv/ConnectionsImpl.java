package bgu.spl.net.srv;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

public class ConnectionsImpl<T> implements Connections<T> {

    // Helper class to store subscription info
    public static class Subscription {
        private final int connectionId;
        private final int subscriptionId;

        public Subscription(int connectionId, int subscriptionId) {
            this.connectionId = connectionId;
            this.subscriptionId = subscriptionId;
        }

        public int getConnectionId() { return connectionId; }
        public int getSubscriptionId() { return subscriptionId; }
    }

    private final ConcurrentHashMap<Integer, ConnectionHandler<T>> handlers = new ConcurrentHashMap<>();
    // Changed value type from Integer to Subscription
    private final ConcurrentHashMap<String, ConcurrentLinkedQueue<Subscription>> topics = new ConcurrentHashMap<>();

    @Override
    public boolean send(int connectionId, T msg) {
        ConnectionHandler<T> handler = handlers.get(connectionId);
        if (handler != null) {
            handler.send(msg);
            return true;
        }
        return false;
    }

    @Override
    public void send(String channel, T msg) {
        ConcurrentLinkedQueue<Subscription> subscribers = topics.get(channel);
        if (subscribers != null) {
            for (Subscription sub : subscribers) {
                // Note: This sends the SAME message object to everyone. 
                // For STOMP unique headers, loop manually in the Protocol using getSubscribers()
                send(sub.getConnectionId(), msg);
            }
        }
    }

    @Override
    public void disconnect(int connectionId) {
        handlers.remove(connectionId);
        // Also remove user from all topics
        for (ConcurrentLinkedQueue<Subscription> queue : topics.values()) {
            queue.removeIf(sub -> sub.getConnectionId() == connectionId);
        }
    }

    @Override
    public void connect(int connectionId, ConnectionHandler<T> handler) {
        handlers.put(connectionId, handler);
    }

    // UPDATE: Now accepts subscriptionId
    public void subscribe(String channel, int connectionId, int subscriptionId) {
        topics.computeIfAbsent(channel, k -> new ConcurrentLinkedQueue<>())
              .add(new Subscription(connectionId, subscriptionId));
    }

    @Override
    public void unsubscribe(String channel, int connectionId) {
        ConcurrentLinkedQueue<Subscription> subscribers = topics.get(channel);
        if (subscribers != null) {
            subscribers.removeIf(sub -> sub.getConnectionId() == connectionId);
        }
    }
    
    // NEW: Getter for the Protocol to perform the unique loop
    public ConcurrentLinkedQueue<Subscription> getSubscribers(String channel) {
        return topics.get(channel);
    }
}