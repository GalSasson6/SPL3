package bgu.spl.net.srv;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

public class ConnectionsImpl<T> implements Connections<T> {
    //. Removed nested Subscription class in favor of top-level bgu.spl.net.srv.Subscription

    private final ConcurrentHashMap<Integer, ConnectionHandler<T>> handlers = new ConcurrentHashMap<>();
    // Changed value type from Integer to Subscription
    private final ConcurrentHashMap<String, ConcurrentLinkedQueue<Subscription>> topics = new ConcurrentHashMap<>(); //. Updated to use top-level Subscription class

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
              .add(new Subscription(connectionId, subscriptionId)); //. Uses top-level Subscription class
    }

    @Override
    public void unsubscribe(String channel, int connectionId) {
        ConcurrentLinkedQueue<Subscription> subscribers = topics.get(channel);
        if (subscribers != null) {
            subscribers.removeIf(sub -> sub.getConnectionId() == connectionId);
        }
    }
    
    // NEW: Getter for the Protocol to perform the unique loop
    public ConcurrentLinkedQueue<Subscription> getSubscribers(String channel) { //. Returns top-level Subscription class list
        return topics.get(channel);
    }
}
