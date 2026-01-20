package bgu.spl.net.srv;

import bgu.spl.net.api.MessageEncoderDecoder;
import bgu.spl.net.api.StompMessagingProtocol;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.net.Socket;

public class BlockingConnectionHandler<T> implements Runnable, ConnectionHandler<T> {

    private final StompMessagingProtocol<T> protocol;
    private final MessageEncoderDecoder<T> encdec;
    private final Socket sock;
    private BufferedInputStream in;
    private BufferedOutputStream out;
    private volatile boolean connected = true;

    public BlockingConnectionHandler(Socket sock, MessageEncoderDecoder<T> reader, StompMessagingProtocol<T> protocol) {
        this.sock = sock;
        this.encdec = reader;
        this.protocol = protocol;
    }

    @Override
    public void run() {
        try (Socket sock = this.sock) { 
            int read;

            in = new BufferedInputStream(sock.getInputStream());
            out = new BufferedOutputStream(sock.getOutputStream());
            System.out.println("**optional** BlockingConnectionHandler started for " + sock.getRemoteSocketAddress());

            while (!protocol.shouldTerminate() && connected && (read = in.read()) >= 0) {
                T nextMessage = encdec.decodeNextByte((byte) read);
                if (nextMessage != null) {
                    System.out.println("**optional** Decoded message in BlockingConnectionHandler");
                    try {
                        protocol.process(nextMessage);
                    } catch (Exception e) {
                        // THIS IS THE CRITICAL FIX: Print why the server is dying
                        System.out.println("CRITICAL SERVER ERROR during process():");
                        e.printStackTrace();
                        // Optional: Send error frame to client before closing if possible
                    }
                }
            }

        } catch (IOException ex) {
            ex.printStackTrace();
        }
    }

    @Override
    public void close() throws IOException {
        connected = false;
        System.out.println("**optional** Closing BlockingConnectionHandler");
        sock.close();
    }

    @Override
    public synchronized void send(T msg) {
        if (msg != null) {
            try {
                System.out.println("**optional** Sending message from BlockingConnectionHandler");
                out.write(encdec.encode(msg));
                out.flush();
            } catch (IOException ex) {
                ex.printStackTrace();
            }
        }
    }
}
