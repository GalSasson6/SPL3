#include "../include/ConnectionHandler.h"
#include "../include/StompFrame.h"
#include "../include/StompProtocol.h"
#include "../include/event.h"

#include <sstream>
#include <fstream>
#include <thread>
#include <mutex>
#include <map>
#include <vector>
#include <iostream>

//Function for parsing login command
void parseLogin(std::string& host, short& port, std::string& username, std::string& password) {
    std::string input;
    std::string block;
    while(std::getline(std::cin, input)){
        std::cout << "**optional** Parsing login input" << std::endl;
        std::stringstream stream(input);
        int count = 0;
        while (stream >> block)
        {
            if (count == 1){
                size_t index = block.find(':');
                if (index == std::string::npos) {
                     std::cerr << "Invalid host:port format" << std::endl;
                     break; 
                }
                host = block.substr(0, index);
                std::string temp_port = block.substr(index + 1);
                try{
                    port = stoi(temp_port);
                }
                catch(std::exception& e){
                    std::cerr << "Invalid port number" << std::endl;
                    break; // Stop parsing this line if port is bad
                }
            }
            else if(count == 2) username = block;
            else if(count == 3) password = block;
            
            // Increment count for EVERY word, even the first one
            count++;
        }
        if(username == "" || password == "" || host == "" || port == 0)
            std::cerr << "Invalid login command" << std::endl;
        else
            break;    
    }
}

void sendEventsFromFileToServer(const std::string& filePath, ConnectionHandler& connectionHandler, const std::string& username, StompProtocol& protocol) {
    try {
        names_and_events data = parseEventsFile(filePath);
        std::cout << "**optional** Loaded events file " << filePath << " with " << data.events.size() << " events" << std::endl;
        for(char &c : data.team_a_name) c = tolower(c);
        for(char &c : data.team_b_name) c = tolower(c);
        std::string game_name = data.team_a_name + "_" + data.team_b_name;
        std::string destination = "/" + game_name;

        if (!protocol.isSubscribed(game_name)) {
            std::cerr << "The user is not subscribed to game " << game_name << std::endl;
            return; 
        }
        
        for (const auto& event : data.events) {
            std::cout << "**optional** Sending event " << event.get_name() << " to destination " << destination << std::endl;
            std::string body = protocol.formatOfEventBody(event, username, data.team_a_name, data.team_b_name);
            protocol.addEvent(destination, body);

            StompFrame stompFrame("SEND", {{"destination", destination}, {"file", filePath}}, body);
            std::string frame_string = stompFrame.toString();

            if (!connectionHandler.sendBytes(frame_string.c_str(), frame_string.length())) {
                std::cout << "Failed to send message" << std::endl;
                break;
            }
        }
    } 
    catch (const std::exception& e) {
        std::cerr << "Error processing events file: " << e.what() << std::endl;
    }
}

//Validation functions
bool checkMinArguments(const std::vector<std::string>& blocks, size_t min) {
    if (blocks.size() < min) {
        std::cerr << "Invalid command format: Not enough arguments" << std::endl;
        return false;
    }
    return true;
}

bool checkUserAuthorized(const std::string& requested_user, const std::string& current_user) {
    if (requested_user != current_user) {
        std::cerr << "Error: Can only request summary for own user" << std::endl;
        return false;
    }
    return true;
}

bool checkfileExists(const std::string& filepath) {
    std::ifstream f(filepath.c_str());
    if (!f.good()) {
        std::cerr << "Error: File not found: " << filepath << std::endl;
        return false;
    }
    return true;
}

//Thread 1 that listen to server socket
// UPDATED SIGNATURE: Added username parameter
void listen_to_socket(ConnectionHandler& connectionHandler, StompProtocol& protocol, const std::string& username) {
    std::string command;
    while (connectionHandler.getLine(command)) {   
        std::cout << "**optional** Received frame command=" << command << std::endl;
        
        int len = command.length();
        while (len > 0 && (command[len-1] == '\n' || command[len-1] == '\r')) {
            command.resize(len-1);
            len--;
        }

        std::string current_line;
        std::map<std::string, std::string> headers;
        while (connectionHandler.getLine(current_line)) {
            int lineLen = current_line.length();
            while (lineLen > 0 && (current_line[lineLen-1] == '\n' || current_line[lineLen-1] == '\r')) {
                current_line.resize(lineLen-1);
                lineLen--;
            }
            if (current_line.empty()) {
                break; 
            }

            size_t index = current_line.find(':');
            if (index != std::string::npos) {
                headers[current_line.substr(0, index)] = current_line.substr(index + 1);
                std::cout << "**optional** Parsed header " << current_line.substr(0, index) << "=" << current_line.substr(index + 1) << std::endl;
            }
            current_line.clear();
        }

        std::string body;
        connectionHandler.getFrameAscii(body, '\0');
        std::cout << "**optional** Received frame body length=" << body.length() << std::endl;
        
        StompFrame frame(command, headers, body);
        
        if (command == "CONNECTED") {
            std::cout << "Login successful" << std::endl;
        }
        else if (command == "RECEIPT") {
            if (protocol.disconnectOnReceipt(frame)) 
                break;
        }
        else if (command == "MESSAGE") {
            // FIX: Prevent saving duplication by ignoring messages sent by ME
            if (body.find("user: " + username) != std::string::npos) {
                 // Do nothing (ignore self-message)
            } else {
                 protocol.saveGameUpdate(frame);
            }
        }
        else if (command == "ERROR") {
            std::cout << "Received ERROR: " << body << std::endl;
            protocol.disconnectOnError(frame);
            break;
        }
        
        command.clear();
    }
}

//Main thread, thread 2 that listen to user typing
void listen_to_keyboard(ConnectionHandler& connectionHandler, int& receipt_counter, const std::string& username, StompProtocol& protocol) {
    std::string input;
    while (std::getline(std::cin, input)) {
        std::cout << "**optional** User input received: " << input << std::endl;
        std::stringstream stream(input);
        std::vector<std::string> blocks;
        std::string block;
        int count = 0;
        while (stream >> block && count < 4) {
            blocks.push_back(block);
            count++;
        }    
        if (count == 0) continue;

        std::string command = blocks[0];
        std::string destination;
        StompFrame stompFrame;

        if (command == "logout"){
            command = "DISCONNECT";
            protocol.setDisconnectReceipt(receipt_counter + 1);
        }
        else if (command == "report"){
            if (!checkMinArguments(blocks, 2)) continue;
            if (!checkfileExists(blocks[1])) continue;
            command = "SEND";
        }
        else if (command == "join"){
            if (!checkMinArguments(blocks, 2)) continue;
            command = "SUBSCRIBE";
            destination = blocks[1];
        }
        else if (command == "exit") {
            if (!checkMinArguments(blocks, 2)) continue;
            command = "UNSUBSCRIBE";
            destination = blocks[1];
        }
        else if(command == "summary"){
            if (!checkMinArguments(blocks, 4)) continue;
            if (!checkUserAuthorized(blocks[2], username)) continue;    
            protocol.createSummaryFile(blocks, username);
            continue;
        }            
        else{
            std::cout << "Invalid command" << std::endl;
            continue;
        }
        
        receipt_counter++;
        std::cout << "**optional** Preparing command=" << command << " receipt=" << receipt_counter << std::endl;
                    
        if (command == "SUBSCRIBE") {
            if (!protocol.subscribeToGame(command, destination, receipt_counter, stompFrame)) 
                continue; 
        }
        else if (command == "UNSUBSCRIBE") {
            if (!protocol.unsubscribeFromTheGame(command, destination, receipt_counter, stompFrame)) 
                continue; 
        }
        else if (command == "SEND") {
            sendEventsFromFileToServer(blocks[1], connectionHandler, username, protocol);
            continue; 
        }
        else if(command == "DISCONNECT")
            stompFrame = StompFrame(command, {{"receipt", std::to_string(receipt_counter)}}, "");
        
        std::string frame_string = stompFrame.toString();
        
        if (!connectionHandler.sendBytes(frame_string.c_str(), frame_string.length())) {
            std::cout << "Failed to send message" << std::endl;
            break;
        }
        if (command == "DISCONNECT") 
            break;
    }
}

int main(int argc, char *argv[]) {
    std::string host;
    short port(0);    
    std::string username;
    std::string password;

    int receipt_counter = 0;
    
    StompProtocol protocol;

    parseLogin(host, port, username, password);
    std::cout << "**optional** Login parsed host=" << host << " port=" << port << " username=" << username << std::endl;

    std::map<std::string, std::string> headers = {
        {"accept-version", "1.2"},
        {"host", host},
        {"login", username},
        {"passcode", password}
    };

    StompFrame connectFrame("CONNECT", headers, "");

    std::string message_to_server = connectFrame.toString();

    ConnectionHandler connectionHandler(host, port);
    
    if (!connectionHandler.connect()) {
        std::cerr << "Could not connect to server" << std::endl;
        return -1;
    }

    std::cout << "**optional** Sending CONNECT frame" << std::endl;
    
    connectionHandler.sendBytes(message_to_server.c_str(), message_to_server.length());

    // UPDATED THREAD CREATION: Added 'username' as the last argument
    std::thread worker_listen_to_socket(listen_to_socket, std::ref(connectionHandler), std::ref(protocol), username);
    listen_to_keyboard(connectionHandler, receipt_counter, username, protocol);

    worker_listen_to_socket.join();
    return 0;
}