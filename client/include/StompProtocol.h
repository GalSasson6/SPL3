#pragma once

#include "../include/StompFrame.h"
#include "../include/event.h"
#include <string>
#include <map>
#include <vector>
#include <mutex>

class StompProtocol {
private:
    std::map<std::string, std::vector<std::string>> game_updates;
    std::map<std::string, int> remember_ids;
    int subscription_counter;
    int disconnect_receipt;
    bool shouldTerminate;
    std::mutex mtx;

public:
    StompProtocol();

    void setDisconnectReceipt(int receipt);
    bool shouldLogout() const;

    bool disconnectOnReceipt(const StompFrame& frame);
    void saveGameUpdate(const StompFrame& frame);
    bool disconnectOnError(const StompFrame& frame);
    
    bool subscribeToGame(const std::string& command, const std::string& destination, int receipt_counter, StompFrame& stompFrame);
    bool unsubscribeFromTheGame(const std::string& command, const std::string& destination, int receipt_counter, StompFrame& stompFrame);
    
    std::string formatOfEventBody(const Event& event, std::string username, std::string team_a, std::string team_b);
    void createSummaryFile(const std::vector<std::string>& blocks, const std::string& username);
    
    void addEvent(const std::string& destination, const std::string& body);
    bool isSubscribed(const std::string& destination) const;
};