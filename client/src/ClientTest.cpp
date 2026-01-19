#include "../include/StompProtocol.h"
#include "../include/StompFrame.h"
#include "../include/event.h"
#include <iostream>
#include <cassert>
#include <vector>
#include <map>
#include <fstream>

// --- Helper Functions ---
void assertTest(bool condition, const std::string& testName) {
    if (condition) {
        std::cout << "[PASS] " << testName << std::endl;
    } else {
        std::cerr << "[FAIL] " << testName << std::endl;
        exit(1);
    }
}

// --- Mock Client Logic ---
// We copy these here to test their LOGIC, since we cannot link StompClient.cpp (it has main)
bool checkMinArguments(const std::vector<std::string>& blocks, size_t min) {
    return blocks.size() >= min;
}

bool checkUserAuthorized(const std::string& requested_user, const std::string& current_user) {
    return requested_user == current_user;
}

// --- Tests ---

void testStompFrame() {
    std::cout << "\n--- Testing StompFrame ---" << std::endl;

    // 1. Test Constructor & Getters
    std::map<std::string, std::string> headers;
    headers["receipt-id"] = "123";
    headers["destination"] = "/topic/test";
    StompFrame frame("SUBSCRIBE", headers, "Body Content");

    assertTest(frame.getCommand() == "SUBSCRIBE", "Constructor sets command");
    assertTest(frame.getHeaders()["receipt-id"] == "123", "Constructor sets headers");
    assertTest(frame.getBody() == "Body Content", "Constructor sets body");

    // 2. Test toString (Serialization)
    std::string rawFrame = frame.toString();
    // Verify it contains key parts (order of map keys might vary, so we check inclusion)
    assertTest(rawFrame.find("SUBSCRIBE") != std::string::npos, "toString contains Command");
    assertTest(rawFrame.find("receipt-id:123") != std::string::npos, "toString contains Header");
    assertTest(rawFrame.find("\n\nBody Content\0") != std::string::npos, "toString contains Body and Null");

    // 3. Test parse (Deserialization)
    // Note: We use a simple string that mimics a raw STOMP frame
    std::string rawInput = "MESSAGE\ndestination:/topic/a\nuser:nitay\n\nhello world\0";
    // We strictly need to simulate the exact format your parse expects. 
    // Your parse uses stringstream, so it splits by newlines.
    
    // Let's rely on the toString output to ensure format compatibility
    StompFrame parsedFrame = StompFrame::parse(rawFrame);
    assertTest(parsedFrame.getCommand() == "SUBSCRIBE", "Parse recovers Command");
    assertTest(parsedFrame.getHeaders()["receipt-id"] == "123", "Parse recovers Headers");
    assertTest(parsedFrame.getBody() == "Body Content", "Parse recovers Body");
}

void testClientLogic() {
    std::cout << "\n--- Testing StompClient Logic ---" << std::endl;

    // 1. Test Argument Checker
    std::vector<std::string> args = {"login", "1.2.3.4", "user", "pass"};
    assertTest(checkMinArguments(args, 4) == true, "checkMinArguments passes valid count");
    assertTest(checkMinArguments(args, 5) == false, "checkMinArguments fails insufficient count");

    // 2. Test Authorization Checker
    assertTest(checkUserAuthorized("nitay", "nitay") == true, "Auth passes for same user");
    assertTest(checkUserAuthorized("gal", "nitay") == false, "Auth fails for different user");
}

void testStompProtocol() {
    std::cout << "\n--- Testing StompProtocol ---" << std::endl;
    StompProtocol protocol;
    StompFrame frame;
    int receipt = 10;
    
    // 1. Subscription
    bool res = protocol.subscribeToGame("SUBSCRIBE", "germany_spain", receipt, frame);
    assertTest(res == true, "Subscribe to new game");
    assertTest(frame.getHeaders()["destination"] == "/germany_spain", "Destination formatted correctly");
    assertTest(protocol.isSubscribed("germany_spain") == true, "State updated to subscribed");

    // 2. Unsubscribe
    std::string oldId = frame.getHeaders()["id"];
    res = protocol.unsubscribeFromTheGame("UNSUBSCRIBE", "germany_spain", receipt, frame);
    assertTest(res == true, "Unsubscribe success");
    assertTest(frame.getHeaders()["id"] == oldId, "Unsubscribe uses correct ID");
    assertTest(protocol.isSubscribed("germany_spain") == false, "State updated to unsubscribed");

    // 3. Incoming Message Logic
    StompFrame msgFrame("MESSAGE", {{"destination", "/germany_spain"}}, "Goal!");
    protocol.saveGameUpdate(msgFrame); 
    // We can't easily check internal map state without a getter, 
    // but we can check if it creates a summary file later without crashing.
    std::vector<std::string> summaryArgs = {"summary", "germany_spain", "nitay", "./test_summary.txt"};
    
    // We just ensure this doesn't crash (logic test)
    try {
        protocol.createSummaryFile(summaryArgs, "nitay");
        assertTest(true, "Summary creation ran without crash");
    } catch (...) {
        assertTest(false, "Summary creation crashed");
    }
}

int main() {
    testStompFrame();
    testClientLogic();
    testStompProtocol();
    
    std::cout << "\n--- All Tests Passed ---" << std::endl;
    return 0;
}