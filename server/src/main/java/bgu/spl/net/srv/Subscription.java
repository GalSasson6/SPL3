package bgu.spl.net.srv;

public class Subscription {
    private final int connectionId;
    private final int subscriptionId;

    public Subscription(int connectionId, int subscriptionId) {
        this.connectionId = connectionId;
        this.subscriptionId = subscriptionId;
    }

    public int getConnectionId() { return connectionId; }
    public int getSubscriptionId() { return subscriptionId; }
}
