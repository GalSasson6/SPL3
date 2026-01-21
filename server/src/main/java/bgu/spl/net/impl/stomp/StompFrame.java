package bgu.spl.net.impl.stomp;
import java.util.HashMap;
import java.util.Map;

public class StompFrame {

    private String command;
    private Map<String, String> headers = new HashMap<>();
    private String body;

    public String getCommand() { return command; }
    public String getHeader(String key) { return headers.get(key); }
    public String getBody() { return body; }

    public static StompFrame parse(String message) {
        System.out.println("**optional** Parsing STOMP frame");
        StompFrame frame = new StompFrame();
        String[] lines = message.split("\n"); 
        
        if (lines.length > 0) {
            frame.command = lines[0].trim(); 
            System.out.println("**optional** Parsed command=" + frame.command);
        }
        int i=1; 

        while (i < lines.length && !lines[i].isEmpty()) { // will stop once theres a empty line 
            String[] headerParts = lines[i].split(":",2); // so when writing ip it wont do problems 
            if (headerParts.length == 2) {
                frame.headers.put(headerParts[0], headerParts[1]);
                System.out.println("**optional** Parsed header " + headerParts[0] + "=" + headerParts[1]);
            }
            i++;
        }

    String rawBody = ""; 
    i++; 

    while (i < lines.length) {
        rawBody += lines[i];
        if (i < lines.length - 1) {
            rawBody += "\n"; 
        }
        i++;
    }

    
    if (rawBody.endsWith("\u0000")) {
        rawBody = rawBody.substring(0, rawBody.length() - 1);
    }

    frame.body = rawBody;
        System.out.println("**optional** Parsed body length=" + rawBody.length());
        return frame;
    }
}
