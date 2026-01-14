package bgu.spl.net.impl.stomp;

import bgu.spl.net.api.StompMessagingProtocol;
import bgu.spl.net.srv.Connections;

public class StompMessagingProtocolImpl<T> implements StompMessagingProtocol<T> {

    private int connectionId;
    private Connections<T> connections;
    private boolean shouldTerminate = false;

    @Override
    public void start(int connectionId, Connections<T> connections) {
        this.connectionId = connectionId;
        this.connections = connections;
    }

    @Override
    public void process(T message) {
        // TODO: implement STOMP frame handling.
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
}