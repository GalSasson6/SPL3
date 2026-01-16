package bgu.spl.net.srv;

//. New top-level helper class to store subscription info (replaces nested class)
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
