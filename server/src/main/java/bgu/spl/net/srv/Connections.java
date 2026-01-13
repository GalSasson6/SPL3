package bgu.spl.net.srv;

import java.io.IOException;

public interface Connections<T> {

    boolean send(int connectionId, T msg);

    void send(String channel, T msg);

    void disconnect(int connectionId);
    
    // You must add these signatures here so the Protocol knows they exist!
    void connect(int connectionId, ConnectionHandler<T> handler);
    
    void subscribe(String channel, int connectionId);
    
    void unsubscribe(String channel, int connectionId);
}