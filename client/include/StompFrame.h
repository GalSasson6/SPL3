#pragma once

#include <string>
#include <map>
#include <vector>

class StompFrame
{
private:
    std::string command = "";
    std::map<std::string,std::string> headers = {};
    std::string body = "";

public:
    StompFrame(const std::string &c, const std::map<std::string, std::string> &h, const std::string &b);
    StompFrame() = default;

    void setCommand(const std::string &c);
    void setHeaders(const std::map<std::string, std::string> &h);
    void setBody(const std::string &c);
   

    std::string getCommand() const;
    std::map<std::string, std::string> getHeaders() const;
    std::string getBody() const;


    static StompFrame parse(const std::string &frame_as_string);
    std::string toString() const;
};