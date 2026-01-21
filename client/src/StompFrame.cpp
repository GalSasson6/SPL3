#include "../include/StompFrame.h"
#include <iostream>
#include <sstream>

StompFrame::StompFrame(const std::string &c, const std::map<std::string, std::string> &h, const std::string &b)
    : command(c), headers(h), body(b) {}

void StompFrame::setCommand(const std::string &c) { command = c; }
void StompFrame::setHeaders(const std::map<std::string, std::string> &h) { headers = h; }
void StompFrame::setBody(const std::string &c) { body = c; }

std::string StompFrame::getCommand() const { return command; }
std::map<std::string, std::string> StompFrame::getHeaders() const { return headers; }
std::string StompFrame::getBody() const { return body; }

StompFrame StompFrame::parse(const std::string &frame_as_string)
{
    std::cout << "**optional** Parsing STOMP frame string" << std::endl;
    std::stringstream stream(frame_as_string);
    std::string current_line;

    std::getline(stream, current_line);
    std::string command = current_line;
    if (!command.empty() && command.back() == '\r')
        command.pop_back();
    std::cout << "**optional** Parsed command=" << command << std::endl;

    std::map<std::string, std::string> headers;

    while (std::getline(stream, current_line))
    {
        if (!current_line.empty() && current_line.back() == '\r')  
            current_line.pop_back();
        

        if (current_line.empty())
            break;
        

        size_t index = current_line.find(':');
        if (index != std::string::npos)
        {
            std::string key = current_line.substr(0, index);
            std::string value = current_line.substr(index + 1);
            headers[key] = value;
            std::cout << "**optional** Parsed header " << key << "=" << value << std::endl;
        }
    }

    std::string body;
    std::getline(stream, body, '\0');
    std::cout << "**optional** Parsed body length=" << body.length() << std::endl;

    return StompFrame(command, headers, body);
}

std::string StompFrame::toString() const
{
    std::string frame = command + "\n";
    for (const auto &header : headers)
    {
        frame += header.first + ":" + header.second + "\n";
    }
    frame += "\n" + body + '\0';
    std::cout << "**optional** Serialized frame command=" << command << " length=" << frame.length() << std::endl;
    return frame;
}
