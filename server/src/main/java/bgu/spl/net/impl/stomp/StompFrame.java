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
        StompFrame frame = new StompFrame();
        String[] lines = message.split("\n"); 
        
        if (lines.length > 0) {
            frame.command = lines[0].trim(); 
        }
        int i=1; 

        while (i < lines.length && !lines[i].isEmpty()) {
            String[] headerParts = lines[i].split(":");
            if (headerParts.length == 2) {
                frame.headers.put(headerParts[0], headerParts[1]);
            }
            i++;
        }
        
        StringBuilder bodyBuilder = new StringBuilder(); //the emtpy line 
        i++;
        while (i < lines.length) {
            bodyBuilder.append(lines[i]);
            if (i < lines.length - 1) bodyBuilder.append("\n"); // Restore newlines
            i++;
        }
        
        // Remove the null character '\u0000' if present at end
        String rawBody = bodyBuilder.toString();
        if (rawBody.endsWith("\u0000")) {
            rawBody = rawBody.substring(0, rawBody.length() - 1);
        }
        frame.body = rawBody;

        return frame;
    }
}