package bgu.spl.net.impl.data;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.util.concurrent.ConcurrentHashMap;

public class Database {
    private final ConcurrentHashMap<String, User> userMap;
    private final ConcurrentHashMap<Integer, User> connectionsIdMap;
    private final String sqlHost;
    private final int sqlPort;

    private Database() {
        userMap = new ConcurrentHashMap<>();
        connectionsIdMap = new ConcurrentHashMap<>();
        // SQL server connection details
        this.sqlHost = "127.0.0.1";
        this.sqlPort = 7778;
    }

    public static Database getInstance() {
        return Instance.instance;
    }

    private String executeSQL(String sql) {
        try (Socket socket = new Socket(sqlHost, sqlPort);
             PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
             BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()))) {
            
            // Send SQL with null terminator
            out.print(sql + '\0');
            out.flush();
            
            // Read response until null terminator
            StringBuilder response = new StringBuilder();
            int ch;
            while ((ch = in.read()) != -1 && ch != '\0') {
                response.append((char) ch);
            }
            
            return response.toString();
            
        } catch (Exception e) {
            System.err.println("SQL Error: " + e.getMessage());
            return "ERROR:" + e.getMessage();
        }
    }

    private String escapeSql(String str) {
        if (str == null) return "";
        return str.replace("'", "''");
    }

    public LoginStatus login(int connectionId, String username, String password) {
        // 1. Check if this specific client connection is already active
        if (connectionsIdMap.containsKey(connectionId)) {
            return LoginStatus.CLIENT_ALREADY_CONNECTED;
        }

        // 2. Check if user exists in RAM (Memory)
        User user = userMap.get(username);
        if (user != null) {
            synchronized (user) {
                if (user.isLoggedIn()) {
                    return LoginStatus.ALREADY_LOGGED_IN;
                }
                if (!user.password.equals(password)) {
                    return LoginStatus.WRONG_PASSWORD;
                }
                // Password match in RAM
                user.login();
                user.setConnectionId(connectionId);
                connectionsIdMap.put(connectionId, user);
                logLogin(username);
                return LoginStatus.LOGGED_IN_SUCCESSFULLY;
            }
        }

        // 3. User not in RAM. Try to Register in DB.
        String insertSql = String.format(
            "INSERT INTO users (username, password, registration_date) VALUES ('%s', '%s', datetime('now'))",
            escapeSql(username), escapeSql(password)
        );
        String res = executeSQL(insertSql);

        if (res.startsWith("SUCCESS") || res.equals("done")) {
            // Case A: New User Successfully Created in DB
            user = new User(connectionId, username, password);
            user.login();
            userMap.put(username, user);
            connectionsIdMap.put(connectionId, user);
            logLogin(username);
            return LoginStatus.ADDED_NEW_USER;
        } else {
            // Case B: User already exists in DB (INSERT failed). Verify Password.
            String selectSql = String.format("SELECT password FROM users WHERE username='%s'", escapeSql(username));
            String queryRes = executeSQL(selectSql);
            
            String dbPassword = parsePasswordFromResponse(queryRes);

            if (dbPassword != null && dbPassword.equals(password)) {
                // Password Correct -> Load user into RAM
                user = new User(connectionId, username, password);
                user.login();
                userMap.put(username, user);
                connectionsIdMap.put(connectionId, user);
                logLogin(username);
                return LoginStatus.LOGGED_IN_SUCCESSFULLY;
            } else {
                return LoginStatus.WRONG_PASSWORD;
            }
        }
    }

    private String parsePasswordFromResponse(String response) {
        // Python returns: "SUCCESS|('mypass',)"
        if (response != null && response.startsWith("SUCCESS")) {
            String[] parts = response.split("\\|");
            if (parts.length > 1) {
                String raw = parts[1].trim(); 
                // Clean up Python tuple syntax: ('pass',) -> pass
                return raw.replace("('", "").replace("',)", "").replace("')", "");
            }
        }
        return null;
    }

    private void logLogin(String username) {
        String sql = String.format(
            "INSERT INTO login_history (username, login_time) VALUES ('%s', datetime('now'))",
            escapeSql(username)
        );
        executeSQL(sql);
    }

    public void logout(int connectionId) {
        User user = connectionsIdMap.get(connectionId);
        if (user != null) {
            String sql = String.format(
                "UPDATE login_history SET logout_time=datetime('now') " +
                "WHERE username='%s' AND logout_time IS NULL " +
                "ORDER BY login_time DESC LIMIT 1",
                escapeSql(user.name)
            );
            executeSQL(sql);
            
            user.logout();
            connectionsIdMap.remove(connectionId);
        }
    }

    public void trackFileUpload(String username, String filename, String gameChannel) {
        String sql = String.format(
            "INSERT INTO file_tracking (username, filename, upload_time, game_channel) " +
            "VALUES ('%s', '%s', datetime('now'), '%s')",
            escapeSql(username), escapeSql(filename), escapeSql(gameChannel)
        );
        executeSQL(sql);
    }

    public void printReport() {
        System.out.println(repeat("=", 80));
        System.out.println("SERVER REPORT - Generated at: " + java.time.LocalDateTime.now());
        System.out.println(repeat("=", 80));
        
        // 1. Users
        System.out.println("\n1. REGISTERED USERS:");
        System.out.println(repeat("-", 80));
        String usersResult = executeSQL("SELECT username, registration_date FROM users ORDER BY registration_date");
        printCleanResult(usersResult, 1);

        // 2. Login History
        System.out.println("\n2. LOGIN HISTORY:");
        System.out.println(repeat("-", 80));
        String loginResult = executeSQL("SELECT username, login_time, logout_time FROM login_history ORDER BY username, login_time DESC");
        printCleanResult(loginResult, 3); // Crude print, but sufficient for debugging

        // 3. Files
        System.out.println("\n3. FILE UPLOADS:");
        System.out.println(repeat("-", 80));
        String filesResult = executeSQL("SELECT username, filename, upload_time, game_channel FROM file_tracking ORDER BY username, upload_time DESC");
        printCleanResult(filesResult, 4);

        System.out.println(repeat("=", 80));
    }

    // Helper to print raw results cleanly (optional utility)
    private void printCleanResult(String result, int expectedFields) {
        if (result.startsWith("SUCCESS")) {
            String[] parts = result.split("\\|");
            for (int i = 1; i < parts.length; i++) {
                System.out.println("   " + parts[i]);
            }
        } else {
            System.out.println("   No data or Error: " + result);
        }
    }

    private String repeat(String str, int times) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < times; i++) sb.append(str);
        return sb.toString();
    }

    private static class Instance {
        static Database instance = new Database();
    }
}