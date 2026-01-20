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
            System.out.println("**optional** Sending message to connectionId=" + connectionId);
            handler.send(msg);
            return true;
        }
        System.out.println("**optional** Failed to send message: no handler for connectionId=" + connectionId);
        return false;
    }

    @Override
    public void send(String channel, T msg) {
        ConcurrentLinkedQueue<Subscription> subscribers = topics.get(channel);
        if (subscribers != null) {
            System.out.println("**optional** Broadcasting message on channel=" + channel + " to " + subscribers.size() + " subscribers");
            for (Subscription sub : subscribers) {
                send(sub.getConnectionId(), msg);
            }
        } else {
            System.out.println("**optional** No subscribers found for channel=" + channel);
        }
    }

    @Override
    public void disconnect(int connectionId) {
        System.out.println("**optional** Disconnecting connectionId=" + connectionId);
        handlers.remove(connectionId);
        for (ConcurrentLinkedQueue<Subscription> queue : topics.values()) {
            queue.removeIf(sub -> sub.getConnectionId() == connectionId);
        }
    }

    @Override
    public void connect(int connectionId, ConnectionHandler<T> handler) {
        System.out.println("**optional** Connecting connectionId=" + connectionId);
        handlers.put(connectionId, handler);
    }

    public void subscribe(String channel, int connectionId, int subscriptionId) {
        System.out.println("**optional** Subscribing connectionId=" + connectionId + " to channel=" + channel + " subscriptionId=" + subscriptionId);
        topics.computeIfAbsent(channel, k -> new ConcurrentLinkedQueue<>())
              .add(new Subscription(connectionId, subscriptionId)); 
    }

    @Override
    public void unsubscribe(String channel, int connectionId) {
        ConcurrentLinkedQueue<Subscription> subscribers = topics.get(channel);
        if (subscribers != null) {
            System.out.println("**optional** Unsubscribing connectionId=" + connectionId + " from channel=" + channel);
            subscribers.removeIf(sub -> sub.getConnectionId() == connectionId);
        } else {
            System.out.println("**optional** Unsubscribe skipped: no subscribers for channel=" + channel);
        }
    }
    
    public ConcurrentLinkedQueue<Subscription> getSubscribers(String channel) { 
        System.out.println("**optional** Fetching subscribers for channel=" + channel);
        return topics.get(channel);
    }
}
//
