package bgu.spl.net.srv;

import java.io.IOException;

public interface Connections<T> {

    boolean send(int connectionId, T msg);

    void send(String channel, T msg);

    void disconnect(int connectionId);
    
    // --- Add these new methods ---
    
    // Registers a new client (used by the Server)
    void connect(int connectionId, ConnectionHandler<T> handler);
    
    // Subscribes a client to a topic (used by the Protocol)
    void subscribe(String channel, int connectionId);
    
    // Unsubscribes a client from a topic (used by the Protocol)
    void unsubscribe(String channel, int connectionId);
}