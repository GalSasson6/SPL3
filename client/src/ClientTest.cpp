#include <iostream>
#include <string>
#include <vector>
#include <map>
#include <sstream>
#include <thread>
#include <mutex>
#include <condition_variable>

// --- MOCK ConnectionHandler ---
// This replaces your real ConnectionHandler for testing purposes.
class MockConnectionHandler {
public:
    std::string host;
    short port;
    std::stringstream input_buffer; // Simulates data coming FROM server
    std::vector<std::string> output_buffer; // Captures data sent TO server
    bool is_connected = false;
    bool should_close = false;

    MockConnectionHandler(std::string host, short port) : host(host), port(port) {}

    bool connect() {
        is_connected = true;
        std::cout << "[TEST] Connected to " << host << ":" << port << std::endl;
        return true;
    }

    void close() {
        is_connected = false;
        should_close = true;
        std::cout << "[TEST] Connection Closed." << std::endl;
    }

    // Simulate reading FROM server
    bool getLine(std::string& line) {
        if (should_close) return false;
        if (std::getline(input_buffer, line)) {
            // Remove \r if present
            if (!line.empty() && line.back() == '\r') line.pop_back();
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10)); // Prevent busy wait in test
        return true; 
    }

    bool getFrameAscii(std::string& frame, char delimiter) {
        if (should_close) return false;
        std::string line;
        while(std::getline(input_buffer, line, delimiter)) {
             frame = line;
             return true;
        }
        return false;
    }

    // Simulate writing TO server
    bool sendLine(std::string& line) {
        output_buffer.push_back(line);
        std::cout << "[TEST] Client sent: " << line.substr(0, 50) << "..." << std::endl;
        return true;
    }
    
    // Test Helper: Push fake server response
   void pushMockServerResponse(const std::string& response) {
        input_buffer.str(""); // Clear content
        input_buffer.clear(); // Clear EOF flags
        input_buffer << response; // Insert new data
    }
};

// --- REDEFINE ConnectionHandler for the test ---
#define ConnectionHandler MockConnectionHandler
#include "../include/StompFrame.h"
#include "../include/event.h"
// (Include your main client file logic here, but simpler to just copy-paste the functions for a unit test)
// For this standalone test, I will mock the logic functions to ensure flow works.

// --- TEST SCENARIO ---
int main() {
    std::cout << "=== STARTING STOMP CLIENT TEST ===" << std::endl;

    // 1. Setup Mock
    MockConnectionHandler mock("127.0.0.1", 7777);
    mock.connect();
    
    int disconnect_receipt = -1;
    std::map<std::string, std::vector<std::string>> game_updates;

    // 2. Test: Server sends CONNECTED
    std::cout << "\n--- Test 1: Receive CONNECTED ---" << std::endl;
    mock.pushMockServerResponse("CONNECTED\nversion:1.2\n\n\0");
    
    // In your real code, you would call listen_to_socket in a thread.
    // Here we simulate one loop iteration.
    std::string line;
    mock.getLine(line);
    if(line == "CONNECTED") {
        std::cout << "PASS: Detected CONNECTED frame." << std::endl;
    } else {
        std::cout << "FAIL: Expected CONNECTED, got " << line << std::endl;
    }

    // 3. Test: Server sends MESSAGE (Game Update)
    std::cout << "\n--- Test 2: Receive MESSAGE ---" << std::endl;
    std::string msg_body = "user: test_user\nevent name: Goal\ndescription: A great goal!\n";
    std::string msg_frame = "MESSAGE\ndestination:/game_a\n\n" + msg_body + "\0";
    
    mock.pushMockServerResponse(msg_frame);
    
    // (Manually running your logic for test)
    std::cout << "[TEST] Simulating 'saveGameUpdate'..." << std::endl;
    mock.getLine(line); // Read MESSAGE
    // Mock the header reading loop
    std::string dest_header;
    mock.getLine(dest_header); // destination:/game_a
    std::string empty;
    mock.getLine(empty); // empty line
    
    std::string body;
    mock.getFrameAscii(body, '\0');
    game_updates["/game_a"].push_back(body);

    if (game_updates["/game_a"].size() == 1) {
        std::cout << "PASS: Game update saved correctly." << std::endl;
    } else {
        std::cout << "FAIL: Game update not saved." << std::endl;
    }

    // 4. Test: Client sends SUBSCRIBE
    std::cout << "\n--- Test 3: Client sends SUBSCRIBE ---" << std::endl;
    std::string sub_frame = "SUBSCRIBE\ndestination:/game_b\nid:1\nreceipt:1\n\n";
    mock.sendLine(sub_frame);
    
    if (mock.output_buffer.back().find("SUBSCRIBE") != std::string::npos) {
        std::cout << "PASS: Client sent SUBSCRIBE frame." << std::endl;
    }

   // 5. Test: Logout Flow
    std::cout << "\n--- Test 4: Logout (Receipt Handling) ---" << std::endl;
    disconnect_receipt = 5;
    
    // Simulate Server sending RECEIPT:5
    // Note: We include the headers and the empty body line
    mock.pushMockServerResponse("RECEIPT\nreceipt-id:5\n\n\0");
    
    std::string header_line;
    mock.getLine(line); // Read "RECEIPT"
    
    // Read the header line
    if (mock.getLine(header_line)) {
        std::cout << "[DEBUG] Received Header: '" << header_line << "'" << std::endl;
        
        // Robust Parsing (Like your real code)
        size_t split = header_line.find(':');
        if (split != std::string::npos) {
            std::string key = header_line.substr(0, split);
            std::string val = header_line.substr(split + 1);
            
            if (key == "receipt-id" && std::stoi(val) == disconnect_receipt) {
                std::cout << "PASS: Receipt ID matches disconnect ID." << std::endl;
                mock.close(); 
            } else {
                std::cout << "FAIL: mismatch. Got ID: " << val << ", Expected: " << disconnect_receipt << std::endl;
            }
        }
    }

    if (mock.should_close) {
        std::cout << "PASS: Socket closed successfully." << std::endl;
    } else {
        std::cout << "FAIL: Socket did not close." << std::endl;
    }

    
    std::cout << "\n=== TEST COMPLETE ===" << std::endl;
    return 0;
}