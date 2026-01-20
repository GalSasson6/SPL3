package bgu.spl.net.srv;

import bgu.spl.net.api.MessageEncoderDecoder;
import bgu.spl.net.api.MessagingProtocol;
import bgu.spl.net.api.StompMessagingProtocol; 
import bgu.spl.net.srv.ConnectionsImpl; 
import java.net.ServerSocket;
import java.net.Socket;
import java.util.function.Supplier;
import java.io.IOException;
public abstract class BaseServer<T> implements Server<T> {

    private final int port;
    private final Supplier<StompMessagingProtocol<T>> protocolFactory;
    private final Supplier<MessageEncoderDecoder<T>> encdecFactory;
    private ServerSocket sock;

    public BaseServer(
            int port,
            Supplier<StompMessagingProtocol<T>> protocolFactory,
            Supplier<MessageEncoderDecoder<T>> encdecFactory) {

        this.port = port;
        this.protocolFactory = protocolFactory;
        this.encdecFactory = encdecFactory;
        this.sock = null;
    }

    @Override
    public void serve() {

        try (ServerSocket serverSock = new ServerSocket(port)) {
            System.out.println("Server started");

            this.sock = serverSock;
            ConnectionsImpl<T> connections = new ConnectionsImpl<>(); 
            int idCounter = 0;

            while (!Thread.currentThread().isInterrupted()) {

                Socket clientSock = serverSock.accept();
                System.out.println("**optional** Accepted new client connection id=" + idCounter);

                StompMessagingProtocol<T> protocol = protocolFactory.get();
                
                ((StompMessagingProtocol) protocol).start(idCounter, (ConnectionsImpl<String>) connections); 

                BlockingConnectionHandler<T> handler = new BlockingConnectionHandler<>(
                        clientSock,
                        encdecFactory.get(),
                        protocol);

                connections.connect(idCounter, handler); 
                System.out.println("**optional** Connection handler created for id=" + idCounter);
                execute(handler);
                idCounter++;
            }
        } catch (IOException ex) {
            ex.printStackTrace(); 
        }

        System.out.println("server closed!!!");
    }

    @Override
    public void close() throws IOException {
        if (sock != null)
            sock.close();
    }

    protected abstract void execute(BlockingConnectionHandler<T>  handler);

}
