package bgu.spl.net.srv;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

public class ConnectionsImpl<T> implements Connections<T> {
    private final ConcurrentHashMap<Integer, ConnectionHandler<T>> handlers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ConcurrentLinkedQueue<Integer>> topics = new ConcurrentHashMap<>();

@Override
    public boolean send(int connectionId, T msg) {
        ConnectionHandler<T> handler = handlers.get(connectionId);
        if (handler != null) {
            handler.send(msg);
            return true;
        }
        return false;
    }
    public void send(String channel, T msg) {
        ConcurrentLinkedQueue<Integer> subscribers = topics.get(channel);
        if (subscribers != null) {
            for (Integer id : subscribers) {
                send(id, msg);
            }
        }
    
    }
    public void disconnect ( int connectionId) {
         handlers.remove(connectionId);

        
    }
    public void connect (int connect, ConnectionHandler<T> handler) {
        handlers.put(connect, handler);
}
    public void subscribe (String channel,int connectionId) {
        if (topics.get(channel) == null) {
            synchronized (topics) {
                if (topics.get(channel) == null) {
                    topics.put(channel, new ConcurrentLinkedQueue<>());
                }
            }
        }
        topics.get(channel).add(connectionId);
    }
    public void unsubscribe(String channel, int connectionId) {
        ConcurrentLinkedQueue<Integer> subscribers = topics.get(channel);
        if (subscribers!= null) {
            subscribers.remove(connectionId);
        }
        
     }
    }
        