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
        std::stringstream stream(input);
        int count = 0;
        while (stream >> block)
        {
            if (count == 0) continue;
            else if(count == 1){
                size_t index = block.find(':');
                host = block.substr(0, index);
                std::string temp_port = block.substr(index + 1);
                try{
                    port = stoi(temp_port);
                }
                catch(std::exception& e){
                    std::cerr << "Invalid port number" << std::endl;
                    return;
                }
            }
            else if(count == 2) username = block;
            else if(count == 3) password = block;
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
        for(char &c : data.team_a_name) c = tolower(c);
        for(char &c : data.team_b_name) c = tolower(c);
        std::string game_name = data.team_a_name + "_" + data.team_b_name;
        std::string destination = "/" + game_name;

        if (!protocol.isSubscribed(game_name)) {
            std::cerr << "The user is not subscribed to game " << game_name << std::endl;
            return; 
        }
        
        for (const auto& event : data.events) {
            std::string body = protocol.formatOfEventBody(event, username, data.team_a_name, data.team_b_name);
            protocol.addEvent(destination, body);

            StompFrame stompFrame("SEND", {{"destination", destination}, {"file", filePath}}, body);
            std::string frame_string = stompFrame.toString();

            if (!connectionHandler.sendLine(frame_string)) {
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
void listen_to_socket(ConnectionHandler& connectionHandler, StompProtocol& protocol) {
    std::string command;
    while (connectionHandler.getLine(command)) {   
        std::string current_line;
        std::map<std::string, std::string> headers;
        while (connectionHandler.getLine(current_line) && !current_line.empty()) {
            size_t index = current_line.find(':');
            if (index != std::string::npos) {
                headers[current_line.substr(0, index)] = current_line.substr(index + 1);
            }
        }
        std::string body;
        connectionHandler.getFrameAscii(body, '\0');
        
        StompFrame frame(command, headers, body);
        
        if (command == "RECEIPT") {
            if (protocol.disconnectOnReceipt(frame)) 
                break;
        }
        else if (command == "MESSAGE") 
            protocol.saveGameUpdate(frame);
        else if (command == "ERROR") {
            if (protocol.disconnectOnError(frame)) 
                break;
        }
    }
}

//Main thread, thread 2 that listen to user typing
void listen_to_keyboard(ConnectionHandler& connectionHandler, int& receipt_counter, const std::string& username, StompProtocol& protocol) {
    std::string input;
    while (std::getline(std::cin, input)) {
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
            std::cerr << "Invalid command" << std::endl;
            continue;
        }
        
        receipt_counter++;
                    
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
        if (!connectionHandler.sendLine(frame_string)) {
            std::cout << "Failed to send message" << std::endl;
            break;
        }
        if (command == "DISCONNECT") 
            break;
    }
}

int main(int argc, char *argv[]) {
    // TODO: implement the STOMP client
    std::string host;
    short port(0);    
    std::string username;
    std::string password;

    int receipt_counter = 0;
    
    StompProtocol protocol;

    parseLogin(host, port, username, password);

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

    connectionHandler.sendLine(message_to_server);

    std::thread worker_listen_to_socket(listen_to_socket, std::ref(connectionHandler), std::ref(protocol));
    listen_to_keyboard(connectionHandler, receipt_counter, username, protocol);

    worker_listen_to_socket.join();
    return 0;
}