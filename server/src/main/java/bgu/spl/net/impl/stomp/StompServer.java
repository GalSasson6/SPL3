package bgu.spl.net.impl.stomp;

import bgu.spl.net.srv.Server;

public class StompServer {

    public static void main(String[] args) {
        // 1. Validation: Ensure we have the port and server type
        if (args.length < 2) {
            System.out.println("Usage: StompServer <port> <server_type>");
            System.exit(1);
        }

        int port = Integer.parseInt(args[0]);
        String serverType = args[1];

        if (serverType.equals("tpc")) {
            Server.threadPerClient(
                port,
                () -> new StompMessagingProtocolImpl(), // Protocol Factory
                () -> new StompMessageEncoderDecoder()  // Encoder/Decoder Factory
            ).serve();

        } else if (serverType.equals("reactor")) {
            Server.reactor(
                Runtime.getRuntime().availableProcessors(), // Number of threads
                port,
                () -> new StompMessagingProtocolImpl(), // Protocol Factory
                () -> new StompMessageEncoderDecoder()  // Encoder/Decoder Factory
            ).serve();

        } else {
            System.out.println("Invalid server type. Use 'tpc' or 'reactor'.");
        }
    }
}