package bgu.spl.net.srv;

import java.io.IOException;

public interface Connections<T> {

    boolean send(int connectionId, T msg);

    void send(String channel, T msg);

    void disconnect(int connectionId);
    
    // Defines that a client has connected (used by the Protocol to register the handler)
    void connect(int connectionId, ConnectionHandler<T> handler);
    
    // UPDATED: Now takes 'subscriptionId' so we can track it per topic
    void subscribe(String channel, int connectionId, int subscriptionId);
    
    void unsubscribe(String channel, int connectionId);
}