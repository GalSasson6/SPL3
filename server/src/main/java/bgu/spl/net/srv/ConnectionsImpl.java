package bgu.spl.net.srv;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

public class ConnectionsImpl<T> implements Connections<T> {

    private final ConcurrentHashMap<Integer, ConnectionHandler<T>> handlers = new ConcurrentHashMap<>();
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
                send(sub.getConnectionId(), msg);
            }
        } else {
        }
    }

    @Override
    public void disconnect(int connectionId) {
        handlers.remove(connectionId);
        for (ConcurrentLinkedQueue<Subscription> queue : topics.values()) {
            queue.removeIf(sub -> sub.getConnectionId() == connectionId);
        }
    }

    @Override
    public void connect(int connectionId, ConnectionHandler<T> handler) {
        handlers.put(connectionId, handler);
    }

    public void subscribe(String channel, int connectionId, int subscriptionId) {
        topics.computeIfAbsent(channel, k -> new ConcurrentLinkedQueue<>())
              .add(new Subscription(connectionId, subscriptionId)); 
    }

    @Override
    public void unsubscribe(String channel, int connectionId) {
        ConcurrentLinkedQueue<Subscription> subscribers = topics.get(channel);
        if (subscribers != null) {
            subscribers.removeIf(sub -> sub.getConnectionId() == connectionId);
        } else {
        }
    }
    
    public ConcurrentLinkedQueue<Subscription> getSubscribers(String channel) { 
        return topics.get(channel);
    }
}
//
