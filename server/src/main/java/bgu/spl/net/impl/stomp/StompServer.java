package bgu.spl.net.impl.stomp;

import bgu.spl.net.srv.Server;
import bgu.spl.net.impl.data.Database;
import java.util.Scanner;              

public class StompServer {

    public static void main(String[] args) {
        if (args.length < 2) {
            System.out.println("Usage: StompServer <port> <server_type>");
            System.exit(1);
        }

        int port = Integer.parseInt(args[0]);
        String serverType = args[1];

        Server<String> server = null; 
        if (serverType.equals("tpc")) {
            server = Server.threadPerClient(
                port,
                () -> new StompMessagingProtocolImpl(), // Protocol Factory
                () -> new StompMessageEncoderDecoder()  // Encoder/Decoder Factory
            );

        } else if (serverType.equals("reactor")) {
            server = Server.reactor(
                Runtime.getRuntime().availableProcessors(), // Number of threads
                port,
                () -> new StompMessagingProtocolImpl(), // Protocol Factory
                () -> new StompMessageEncoderDecoder()  // Encoder/Decoder Factory
            );

        } else {
            System.out.println("Invalid server type. Use 'tpc' or 'reactor'.");
            return; 
        }

        Server<String> finalServer = server;
        new Thread(() -> {
             try {
                 finalServer.serve();
             } catch (Exception e) {
                 e.printStackTrace();
             }
        }).start();

        Scanner scanner = new Scanner(System.in);
        System.out.println("Server started. Type 'report' to see database stats.");

        while (scanner.hasNextLine()) {
            String command = scanner.nextLine();
            if (command.equalsIgnoreCase("report")) {
                Database.getInstance().printReport();
            } else if (command.equalsIgnoreCase("stop")) {
                System.out.println("Stopping server...");
                try {
                    finalServer.close();
                } catch (Exception e) {}
                break;
            }
        }
        scanner.close();
    }
}