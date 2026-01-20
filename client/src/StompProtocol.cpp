#include "../include/StompProtocol.h"
#include <iostream>
#include <fstream>
#include <sstream>

StompProtocol::StompProtocol() 
    : game_updates(), remember_ids(), subscription_counter(0), disconnect_receipt(-1), shouldTerminate(false), mtx() {}

void StompProtocol::setDisconnectReceipt(int receipt) {
    std::cout << "**optional** Setting disconnect receipt to " << receipt << std::endl;
    disconnect_receipt = receipt;
}

bool StompProtocol::shouldLogout() const {
    return shouldTerminate;
}

bool StompProtocol::disconnectOnReceipt(const StompFrame& frame) {
    if (frame.getHeaders().count("receipt-id")) {
        try {
            int value = std::stoi(frame.getHeaders().at("receipt-id"));
            if (value == disconnect_receipt) {
                std::cout << "**optional** Disconnect receipt matched: " << value << std::endl;
                shouldTerminate = true; 
                return true; 
            }
        } catch (std::exception& e) {
            std::cerr << "Invalid RECEIPT frame" << std::endl;
        }
    } else {
        std::cerr << "Invalid RECEIPT frame" << std::endl;
    }
    return false; 
}

void StompProtocol::saveGameUpdate(const StompFrame& frame) {
    std::string destination;
    if (frame.getHeaders().count("destination")) {
        destination = frame.getHeaders().at("destination");
    }

    if (destination.empty()) {
        std::cerr << "Invalid MESSAGE frame: missing destination" << std::endl;
    } else {
        std::lock_guard<std::mutex> lock(mtx);
        game_updates[destination].push_back(frame.getBody());
        std::cout << "**optional** Saved update for destination=" << destination << " total=" << game_updates[destination].size() << std::endl;
    }
}

bool StompProtocol::disconnectOnError(const StompFrame& frame) {
    std::cerr << "ERROR frame received from server: " << frame.getBody() << std::endl;
    std::cout << "**optional** Disconnecting due to ERROR frame" << std::endl;
    shouldTerminate = true;
    return true; 
}

bool StompProtocol::subscribeToGame(const std::string& command, const std::string& destination, int receipt_counter, StompFrame& stompFrame) {
    try {
        remember_ids.at(destination);
        std::cout << "Already subscribed to " << destination << std::endl;
        std::cout << "**optional** Subscribe skipped, already subscribed to " << destination << std::endl;
        return false;
    }
    catch(std::out_of_range& e) {
        subscription_counter++;
        remember_ids[destination] = subscription_counter;
        stompFrame = StompFrame(command, {{"destination", "/" + destination}, {"id", std::to_string(subscription_counter)}, {"receipt", std::to_string(receipt_counter)}}, "");
        std::cout << "**optional** Subscribing to " << destination << " with id=" << subscription_counter << " receipt=" << receipt_counter << std::endl;
        return true;
    }
}

bool StompProtocol::unsubscribeFromTheGame(const std::string& command, const std::string& destination, int receipt_counter, StompFrame& stompFrame) {
    try {
        int id = remember_ids.at(destination);
        stompFrame = StompFrame(command, {{"id", std::to_string(id)}, {"receipt", std::to_string(receipt_counter)}}, "");
        remember_ids.erase(destination);
        std::cout << "**optional** Unsubscribing from " << destination << " with id=" << id << " receipt=" << receipt_counter << std::endl;
        return true;
    }
    catch(std::out_of_range& e) {
        std::cerr << "Not subscribed to " << destination << std::endl;
        std::cout << "**optional** Unsubscribe skipped, not subscribed to " << destination << std::endl;
        return false;
    }
}

std::string StompProtocol::formatOfEventBody(const Event& event, std::string username, std::string team_a, std::string team_b) {
    std::string body = "user: " + username + "\n";
    body += "team a: " + team_a + "\n";
    body += "team b: " + team_b + "\n";
    body += "event name: " + event.get_name() + "\n";
    body += "time: " + std::to_string(event.get_time()) + "\n";

    // --- FIX STARTS HERE ---
    // Iterate over the maps to add real data instead of "..."
    
    body += "general game updates:\n";
    for (const auto& pair : event.get_game_updates()) {
        body += pair.first + ":" + pair.second + "\n";
    }

    body += "team a updates:\n";
    for (const auto& pair : event.get_team_a_updates()) {
        body += pair.first + ":" + pair.second + "\n";
    }

    body += "team b updates:\n";
    for (const auto& pair : event.get_team_b_updates()) {
        body += pair.first + ":" + pair.second + "\n";
    }
    // --- FIX ENDS HERE ---

    body += "description:\n" + event.get_discription();
    
    return body;
}


void StompProtocol::createSummaryFile(const std::vector<std::string>& blocks, const std::string& username) {
    try {
        if (blocks.size() < 4) {
            std::cerr << "Invalid summary command format" << std::endl;
            return;
        }
        std::string game_name = blocks[1];
        std::string for_username = blocks[2];
        std::string file_path = blocks[3];
        std::cout << "**optional** Creating summary for game=" << game_name << " user=" << for_username << " file=" << file_path << std::endl;

        if (for_username != username) {
            std::cerr << "Can only request summary for own user" << std::endl;
            return;
        }

        std::lock_guard<std::mutex> lock(mtx);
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
        for (auto const& pair : general_stats)
            file << pair.first << ": " << pair.second << std::endl;

        file << "Team A stats:" << std::endl;
        for (auto const& pair : team_a_stats)
            file << pair.first << ": " << pair.second << std::endl;

        file << "Team B stats:" << std::endl;
        for (auto const& pair : team_b_stats)
            file << pair.first << ": " << pair.second << std::endl;
        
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
        std::cout << "**optional** Summary file written to " << file_path << std::endl;
        return; 

    } catch (std::exception& e) {
        std::cerr << "Invalid summary command format" << std::endl;
        return;
    }
}

void StompProtocol::addEvent(const std::string& destination, const std::string& body) {
    std::lock_guard<std::mutex> lock(mtx);
    game_updates[destination].push_back(body);
    std::cout << "**optional** Added local event for destination=" << destination << " total=" << game_updates[destination].size() << std::endl;
}

bool StompProtocol::isSubscribed(const std::string& destination) const {
    std::cout << "**optional** Checking subscription for destination=" << destination << std::endl;
    return remember_ids.find(destination) != remember_ids.end();
}
