#include "../include/ConnectionHandler.h"
#include "../include/StompFrame.h"
#include "../include/event.h"

#include <sstream>
#include <fstream>

#include <thread>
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
			if (count == 0)
			{
				continue;
			}
			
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
			else if(count == 2){
				username = block;
			}
			else if(count == 3){
				password = block;
			}
			count++;
		}
		if(username == "" || password == "" || host == "" || port == 0)
			std::cerr << "Invalid login command" << std::endl;
		else
			break;	
	}
}



//Functions for reading events from server socket

bool disconnectOnReceipt(ConnectionHandler& connectionHandler, int disconnect_receipt) {
    std::string header_line;
    if (connectionHandler.getLine(header_line)) {
        size_t index = header_line.find(':');
        if (index != std::string::npos) {
            std::string key = header_line.substr(0, index);
            std::string value_string = header_line.substr(index + 1);
            
            try {
                int value = std::stoi(value_string);
                if (key == "receipt-id") {
                    if (value == disconnect_receipt) {
                        connectionHandler.close();
                        return true; 
                    }
                } else {
                    std::cerr << "Invalid RECEIPT frame" << std::endl;
                }
            } catch (std::exception& e) {
                std::cerr << "Invalid RECEIPT frame" << std::endl;
            }
        }
    }
    return false; 
}

void saveGameUpdate(ConnectionHandler& connectionHandler, std::map<std::string, std::vector<std::string>>& game_updates) {
    std::string current_line;
    std::string destination;
    
    while (connectionHandler.getLine(current_line) && !current_line.empty()) {
        size_t index = current_line.find(':');
        if (index != std::string::npos) {
            std::string key = current_line.substr(0, index);
            std::string value = current_line.substr(index + 1);
            if (key == "destination") {
                destination = value;
            }
        }
    }

    if (destination.empty()) {
        std::cerr << "Invalid MESSAGE frame: missing destination" << std::endl;
        std::string trash;
        connectionHandler.getFrameAscii(trash, '\0'); 
    } else {
        std::string body;
        if (connectionHandler.getFrameAscii(body, '\0')) {
            game_updates[destination].push_back(body);
        }
    }
}

bool disconnectOnError(ConnectionHandler& connectionHandler) {
    std::string error_message;
    if (connectionHandler.getFrameAscii(error_message, '\0')) {
        std::cerr << "ERROR frame received from server: " << error_message << std::endl;
        connectionHandler.close();
        return true; 
    }
    return false;
}
//Validation function
void ignoreUnknownCommand(ConnectionHandler& connectionHandler) {
    std::string current_line;
    while (connectionHandler.getLine(current_line) && !current_line.empty()) {
    }    
    std::string trash;
    connectionHandler.getFrameAscii(trash, '\0');
}

//Thread 1 that listen to server socket
void listen_to_socket( ConnectionHandler& connectionHandler, int& disconnect_receipt, std::map<std::string, std::vector<std::string>>& game_updates) {	
	std::string current_line;
	while (connectionHandler.getLine(current_line)) {	
		std::string frame_string;
		if (current_line == "RECEIPT") {
    		if (disconnectOnReceipt(connectionHandler, disconnect_receipt)) 
        		break;
    		
		}
		else if (current_line == "MESSAGE") 
    		saveGameUpdate(connectionHandler, game_updates);
			
		else if (current_line == "ERROR") {
    		if (disconnectOnError(connectionHandler)) 
        		break;
		}
		else 
			ignoreUnknownCommand(connectionHandler);
	}
}


//Functions from listening to keyboard input
std::string formatOfEventBody(const Event& event, std::string username, std::string team_a, std::string team_b) {  //for function sendEventsFromFileToServer
    std::string body = "user: " + username + "\n";
    body += "team a: " + team_a + "\n";
    body += "team b: " + team_b + "\n";
    body += "event name: " + event.get_name() + "\n";
    body += "time: " + std::to_string(event.get_time()) + "\n";
    body += "general game updates: ...\n"; 
    body += "team a updates: ...\n";       
    body += "team b updates: ...\n";       
    body += "description: " + event.get_discription();
    return body;
}

void createSummaryFile(const std::vector<std::string>& blocks, const std::string& username, std::map<std::string, std::vector<std::string>>& game_updates) {
    try {
        if (blocks.size() < 4) {
            std::cerr << "Invalid summary command format" << std::endl;
            return;
        }
        std::string game_name = blocks[1];
        std::string for_username = blocks[2];
        std::string file_path = blocks[3];

        if (for_username != username) {
            std::cerr << "Can only request summary for own user" << std::endl;
            return;
        }

        if (game_updates.find(game_name) == game_updates.end()) {
             if (game_updates.find("/" + game_name) != game_updates.end()) {
                game_name = "/" + game_name;
             } else {
                std::cerr << "Error: Game not found" << std::endl;
                return;
             }
        }

        std::vector<std::string>& updates = game_updates[game_name];

		if (updates.empty()) {
    		std::cerr << "Error: No events recorded for this game yet." << std::endl;
    	return;
		}
		
        std::string last_event = updates.back();

        std::stringstream stream_lines(last_event);
        std::string current_line;

        std::map<std::string, std::string> general_stats;
        std::map<std::string, std::string> team_a_stats;
        std::map<std::string, std::string> team_b_stats;

        int mode = -1; 
        while (std::getline(stream_lines, current_line)) {
            if (current_line == "general game updates:") mode = 0;
            else if (current_line == "team a updates:") mode = 1;
            else if (current_line == "team b updates:") mode = 2;
            else if (current_line == "description:") break;
            else {
                size_t index = current_line.find(':');
                if (index != std::string::npos) {
                    std::string key = current_line.substr(0, index);
                    std::string value = current_line.substr(index + 1);
                    if (mode == 0) general_stats[key] = value;
                    else if (mode == 1) team_a_stats[key] = value;
                    else if (mode == 2) team_b_stats[key] = value;
                }
            }
        }

        std::ofstream file(file_path);
        if (!file.is_open()) {
            std::cerr << "Error: Could not open file" << std::endl;
            return;
        }

        file << "Battle of " << game_name.substr(1) << std::endl;
        file << "Game stats:" << std::endl;
        
        file << "General stats:" << std::endl;
        for (auto const& [key, val] : general_stats) file << key << ": " << val << std::endl;

        file << "Team A stats:" << std::endl;
        for (auto const& [key, val] : team_a_stats) file << key << ": " << val << std::endl;

        file << "Team B stats:" << std::endl;
        for (auto const& [key, val] : team_b_stats) file << key << ": " << val << std::endl;

        file << "Game event reports:" << std::endl;

        for (const std::string& event : updates) {
            std::stringstream stream_event(event);
            std::string event_line;
            std::string user, event_name, time, description;
            bool reading_description = false;

            while (std::getline(stream_event, event_line)) {
                if (reading_description) description += event_line + "\n";
                else if (event_line == "description:") reading_description = true;
                else {
                    size_t index = event_line.find(':');
                    if (index != std::string::npos) {
                        std::string key = event_line.substr(0, index);
                        std::string value = event_line.substr(index + 1);
                        if (key == "user") user = value;
                        else if (key == "event name") event_name = value;
                        else if (key == "time") time = value;
                    }
                }
            }
            if (user == " " + for_username || user == for_username) {
                file << time << " - " << event_name << ":" << std::endl;
                file << description << std::endl;
            }
        }
        file.close();
        std::cout << "Summary updated" << std::endl;
        return; 

    } catch (std::exception& e) {
        std::cerr << "Invalid summary command format" << std::endl;
        return;
    }
}

bool subscribeToGame(const std::string& command, const std::string& destination, std::map<std::string, int>& remember_ids, int& subscription_counter, int receipt_counter, StompFrame& stompFrame) {
    try {
        remember_ids.at(destination);
        std::cout << "Already subscribed to " << destination << std::endl;
        return false;
    }
    catch(std::out_of_range& e) {
        subscription_counter++;
        remember_ids[destination] = subscription_counter;
        stompFrame = StompFrame(command, {{"destination", "/" + destination}, {"id", std::to_string(subscription_counter)}, {"receipt", std::to_string(receipt_counter)}}, "");
        return true;
    }
}

void sendEventsFromFileToServer(const std::string& filePath, ConnectionHandler& connectionHandler, const std::string& username) {
    try {
        names_and_events data = parseEventsFile(filePath);
        std::string destination = "/" + data.team_a_name + "_" + data.team_b_name;
        
        for (const auto& event : data.events) {
            std::string body = formatOfEventBody(event, username, data.team_a_name, data.team_b_name);
            StompFrame stompFrame("SEND", {{"destination", destination}}, body);
            std::string frame_string = stompFrame.toString();
            if (!connectionHandler.sendLine(frame_string)) {
                std::cout << "Failed to send message" << std::endl;
                break;
            }
        }
    } catch (const std::exception& e) {
        std::cerr << "Error processing events file: " << e.what() << std::endl;
    }
}

bool unsubscribeFromTheGame(const std::string& command, const std::string& destination, std::map<std::string, int>& remember_ids, int receipt_counter, StompFrame& stompFrame) {
    try {
        int id = remember_ids.at(destination);
        stompFrame = StompFrame(command, {{"id", std::to_string(id)}, {"receipt", std::to_string(receipt_counter)}}, "");
        remember_ids.erase(destination);
        return true;
    }
    catch(std::out_of_range& e) {
        std::cerr << "Not subscribed to " << destination << std::endl;
        return false;
    }
}

//Validation functions
bool checkMinArguments(const std::vector<std::string>& blocks, int min) {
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

//Main thread, thread 2 that listen to user typing
void listen_to_keyboard(ConnectionHandler& connectionHandler, int& subscription_counter, int& receipt_counter, const std::string& username, int& disconnect_receipt, std::map<std::string, std::vector<std::string>>& game_updates) {
	std::string input;

	std::map<std::string, int> remember_ids;

	while (std::getline(std::cin, input)) {
		std::stringstream stream(input);
		std::vector<std::string> blocks;
		std::string block;
		int count = 0;
		while (stream >> block && count < 4) {
    		blocks.push_back(block);
			count++;
		}	
		if (count == 0) {
			continue;
		}
		std::string command = blocks[0];
		std::string destination;
		StompFrame stompFrame;
		if (command == "logout"){
			command = "DISCONNECT";
			disconnect_receipt = receipt_counter + 1;
		}
		else if (command == "report"){
			if (!checkMinArguments(blocks, 2)) 
				continue;
    		if (!checkfileExists(blocks[1])) 
				continue;
			command = "SEND";
    	}
		else if (command == "join"){
			if (!checkMinArguments(blocks, 2)) 
				continue;
			command = "SUBSCRIBE";
			destination = blocks[1];
		}
		else if (command == "exit")	{
			if (!checkMinArguments(blocks, 2)) 
				continue;
			command = "UNSUBSCRIBE";
			destination = blocks[1];

		}
		else if(command == "summary"){
			if (!checkMinArguments(blocks, 4)) 
				continue;
    		if (!checkUserAuthorized(blocks[2], username)) 
				continue;	
			createSummaryFile(blocks, username, game_updates);
			continue;
		}			
			
		else{
			std::cerr << "Invalid command" << std::endl;
			continue;
		}
	
		
		receipt_counter++;
					
		if (command == "SUBSCRIBE") {
    		if (!subscribeToGame(command, destination, remember_ids, subscription_counter, receipt_counter, stompFrame)) {
        		continue; 
    		}
}
		else if (command == "UNSUBSCRIBE") {
    		if (!unsubscribeFromTheGame(command, destination, remember_ids, receipt_counter, stompFrame)) {
        		continue; 
    		}
}
		else if (command == "SEND") {
    		sendEventsFromFileToServer(blocks[1], connectionHandler, username);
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

	int subscription_counter = 0;
	int receipt_counter = 0;
	int disconnect_receipt = -1;
	std::map<std::string, std::vector<std::string>> game_updates;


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


	std::thread worker_listen_to_socket(listen_to_socket, std::ref(connectionHandler), std::ref(disconnect_receipt), std::ref(game_updates));

	listen_to_keyboard(connectionHandler, subscription_counter, receipt_counter, username, disconnect_receipt, game_updates);

	worker_listen_to_socket.join();
	return 0;
	
}
