// RabbitMQ publisher that reads robot positions from a JSON file and publishes each item
// Requires: rabbitmq-c and nlohmann_json (header-only)

#include <iostream>
#include <fstream>
#include <string>
#include <cstdlib>
#include <thread>
#include <chrono>
#include <vector>
#include <sstream>
#include <iomanip>
#define _USE_MATH_DEFINES
#include <cmath>



// nlohmann_json
#include <nlohmann/json.hpp>

// rabbitmq-c
extern "C" {
#include <amqp.h>
#include <amqp_framing.h>
#include <amqp_tcp_socket.h>
}

using json = nlohmann::json;

// Portable PI constant (avoids MSVC M_PI macro dependency)
static constexpr double kPi = 3.141592653589793238462643383279502884;

static std::string getenv_or(const char* name, const char* def) {
    const char* v = std::getenv(name);
    return v ? std::string(v) : std::string(def);
}

static void die_on_amqp_error(amqp_rpc_reply_t x, const char *context) {
    switch (x.reply_type) {
    case AMQP_RESPONSE_NORMAL:
        return;
    case AMQP_RESPONSE_NONE:
        std::cerr << context << ": missing RPC reply type" << std::endl;
        break;
    case AMQP_RESPONSE_LIBRARY_EXCEPTION:
        std::cerr << context << ": " << amqp_error_string2(x.library_error) << std::endl;
        break;
    case AMQP_RESPONSE_SERVER_EXCEPTION:
        if (x.reply.id == AMQP_CONNECTION_CLOSE_METHOD) {
            amqp_connection_close_t *m = (amqp_connection_close_t *) x.reply.decoded;
            std::cerr << context << ": server connection error " << m->reply_code
                      << ": " << std::string((char*)m->reply_text.bytes, (size_t)m->reply_text.len) << std::endl;
        } else if (x.reply.id == AMQP_CHANNEL_CLOSE_METHOD) {
            amqp_channel_close_t *m = (amqp_channel_close_t *) x.reply.decoded;
            std::cerr << context << ": server channel error " << m->reply_code
                      << ": " << std::string((char*)m->reply_text.bytes, (size_t)m->reply_text.len) << std::endl;
        } else {
            std::cerr << context << ": unknown server error, method id 0x" << std::hex << x.reply.id << std::dec << std::endl;
        }
        break;
    }
    std::exit(1);
}

void print_usage() {
    std::cout << "\n========================================" << std::endl;
    std::cout << "  RabbitMQ Robot Position Publisher" << std::endl;
    std::cout << "========================================\n" << std::endl;
    
    std::cout << "USAGE:" << std::endl;
    std::cout << "  rabbitMQ-server [json_path] [queue_name] [mode]\n" << std::endl;
    
    std::cout << "ARGUMENTS:" << std::endl;
    std::cout << "  json_path   - Path to robot positions JSON file (default: robot-joint-pos.json)" << std::endl;
    std::cout << "  queue_name  - RabbitMQ queue name (default: robot.positions)" << std::endl;
    std::cout << "  mode        - Operating mode: 'auto' or 'user' (default: auto)\n" << std::endl;
    
    std::cout << "ENVIRONMENT VARIABLES:" << std::endl;
    std::cout << "  RABBITMQ_HOST  - RabbitMQ host (default: localhost)" << std::endl;
    std::cout << "  RABBITMQ_PORT  - RabbitMQ port (default: 5672)" << std::endl;
    std::cout << "  RABBITMQ_USER  - Username (default: guest)" << std::endl;
    std::cout << "  RABBITMQ_PASS  - Password (default: guest)" << std::endl;
    std::cout << "  RABBITMQ_VHOST - Virtual host (default: /)" << std::endl;
    std::cout << "  RABBITMQ_QUEUE - Queue name (default: robot.positions)" << std::endl;
    std::cout << "  MODE           - Operating mode (default: auto)\n" << std::endl;
    
    std::cout << "MODES:" << std::endl;
    std::cout << "  auto - Automatically publishes robot positions from JSON file with timing" << std::endl;
    std::cout << "         Loops continuously through the position data\n" << std::endl;
    std::cout << "  user - Interactive mode for manual robot control" << std::endl;
    std::cout << "         Commands:" << std::endl;
    std::cout << "           <joint> : <degrees>  - Set joint position (1-based index)" << std::endl;
    std::cout << "                                  Example: 1 : 90" << std::endl;
    std::cout << "           bend                 - Send bend command" << std::endl;
    std::cout << "           variant:<number>     - Send variant command" << std::endl;
    std::cout << "                                  Example: variant:2" << std::endl;
    std::cout << "           quit / q / exit      - Exit the program\n" << std::endl;
    std::cout << "========================================\n" << std::endl;
}

int main(int argc, char** argv) {
    // Print usage instructions
    print_usage();
    
    // Defaults (can be overridden by env or CLI)
    std::string json_path = argc >= 2 ? argv[1] : std::string("C:/Users/Dennis/Downloads/robot-joint-pos/robot-joint-pos.json");
    std::string queue_name = argc >= 3 ? argv[2] : getenv_or("RABBITMQ_QUEUE", "robot.positions");
    std::string mode = argc >= 4 ? argv[3] : getenv_or("MODE", "auto"); // "auto" or "user"
    std::string host = getenv_or("RABBITMQ_HOST", "localhost");
    int port = 0;
    try {
        port = std::stoi(getenv_or("RABBITMQ_PORT", "5672"));
    } catch (...) {
        port = 5672;
    }
    std::string user = getenv_or("RABBITMQ_USER", "guest");
    std::string pass = getenv_or("RABBITMQ_PASS", "guest");
    std::string vhost = getenv_or("RABBITMQ_VHOST", "/");

    // Print current configuration
    std::cout << "CURRENT CONFIGURATION:" << std::endl;
    std::cout << "  JSON File:  " << json_path << std::endl;
    std::cout << "  Queue Name: " << queue_name << std::endl;
    std::cout << "  Mode:       " << mode << std::endl;
    std::cout << "  Host:       " << host << ":" << port << std::endl;
    std::cout << "  User:       " << user << std::endl;
    std::cout << "  VHost:      " << vhost << std::endl;
    std::cout << "========================================\n" << std::endl;

    // Read JSON file
    std::ifstream in(json_path);
    if (!in.is_open()) {
        std::cerr << "Failed to open JSON file: " << json_path << std::endl;
        return 1;
    }
    json root;
    try {
        in >> root;
    } catch (const std::exception& e) {
        std::cerr << "Failed to parse JSON: " << e.what() << std::endl;
        return 1;
    }

    if (!root.contains("robot_positions") || !root["robot_positions"].is_array()) {
        std::cerr << "JSON does not contain an array named 'robot_positions'" << std::endl;
        return 1;
    }

    // Setup RabbitMQ connection
    amqp_connection_state_t conn = amqp_new_connection();
    amqp_socket_t* socket = amqp_tcp_socket_new(conn);
    if (!socket) {
        std::cerr << "Failed to create TCP socket" << std::endl;
        return 1;
    }
    int status = amqp_socket_open(socket, host.c_str(), port);
    if (status) {
        std::cerr << "Failed to open TCP socket to " << host << ":" << port
                  << ", error: " << amqp_error_string2(status) << std::endl;
        return 1;
    }

    die_on_amqp_error(amqp_login(conn, vhost.c_str(), 0, 131072, 0, AMQP_SASL_METHOD_PLAIN,
                                 user.c_str(), pass.c_str()), "Logging in");

    amqp_channel_open(conn, 1);
    die_on_amqp_error(amqp_get_rpc_reply(conn), "Opening channel");

    // Declare the queue (durable=false by default here; set to true if you want durability)
    amqp_queue_declare_ok_t* r = amqp_queue_declare(
        conn, 1, amqp_cstring_bytes(queue_name.c_str()), 0 /*passive*/, 1 /*durable*/,
        0 /*exclusive*/, 0 /*auto_delete*/, amqp_empty_table);
    (void)r; // not used further, but ensures declare happens
    die_on_amqp_error(amqp_get_rpc_reply(conn), "Declaring queue");

    // Helper to parse timestamps of the form YYYY-MM-DDTHH:MM:SS(.ffffff)Z to microseconds since epoch
    auto days_from_civil = [](int y, unsigned m, unsigned d) -> long long {
        // Howard Hinnant's algorithm
        y -= m <= 2;
        const int era = (y >= 0 ? y : y - 399) / 400;
        const unsigned yoe = (unsigned)(y - era * 400);      // [0, 399]
        const unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1; // [0, 365]
        const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;         // [0, 146096]
        return era * 146097LL + (long long)doe - 719468LL; // days since 1970-01-01
    };

    auto parse_iso8601_us = [&](const std::string& s, bool& ok) -> long long {
        // Expect: YYYY-MM-DDTHH:MM:SS(.ffffff)Z
        ok = false;
        if (s.size() < 20) return 0; // minimal length without fraction is 20 (e.g., 2025-10-30T14:12:19Z)
        try {
            int y = std::stoi(s.substr(0, 4));
            unsigned mo = (unsigned)std::stoi(s.substr(5, 2));
            unsigned d = (unsigned)std::stoi(s.substr(8, 2));
            unsigned hh = (unsigned)std::stoi(s.substr(11, 2));
            unsigned mm = (unsigned)std::stoi(s.substr(14, 2));
            unsigned ss = (unsigned)std::stoi(s.substr(17, 2));

            long long us = 0;
            // Fractional seconds
            if (s.size() > 20 && s[19] == '.') {
                // find 'Z' or end
                size_t frac_start = 20;
                size_t frac_end = s.find_first_of("Zz", frac_start);
                if (frac_end == std::string::npos) frac_end = s.size();
                std::string frac = s.substr(frac_start, frac_end - frac_start);
                // take up to 6 digits (microseconds), pad right with zeros
                if (frac.size() > 6) frac = frac.substr(0, 6);
                while (frac.size() < 6) frac.push_back('0');
                us = std::stoll(frac);
            }

            long long days = days_from_civil(y, mo, d);
            long long sec = days * 24LL * 3600LL + hh * 3600ULL + mm * 60ULL + ss;
            ok = true;
            return sec * 1000000LL + us;
        } catch (...) {
            return 0;
        }
    };

    // Pre-extract timestamps (in microseconds) for pacing
    const auto& arr = root["robot_positions"];
    const size_t N = arr.size();
    if (N == 0) {
        std::cerr << "robot_positions is empty" << std::endl;
        return 1;
    }

    std::vector<long long> ts_us;
    ts_us.reserve(N);
    bool any_parse_fail = false;
    for (size_t i = 0; i < N; ++i) {
        const auto& item = arr[i];
        long long t = 0;
        if (item.contains("timestampUtc") && item["timestampUtc"].is_string()) {
            bool ok;
            t = parse_iso8601_us(item["timestampUtc"].get<std::string>(), ok);
            if (!ok) any_parse_fail = true;
        } else {
            any_parse_fail = true;
        }
        ts_us.push_back(t);
    }
    if (any_parse_fail) {
        // silent: do not print warnings in quiet mode
    }
    long long total_span = ts_us.back() - ts_us.front();
    if (total_span <= 0) {
        // Fallback to small per-message delay if timestamps are non-increasing
        total_span = 0;
        // silent
    }

    amqp_basic_properties_t props;
    props._flags = AMQP_BASIC_CONTENT_TYPE_FLAG | AMQP_BASIC_DELIVERY_MODE_FLAG;
    props.content_type = amqp_cstring_bytes("application/json");
    props.delivery_mode = 2; // persistent, maybe set to one to reduce latency

    auto publish_json = [&](const json& j) {
        std::string payload = j.dump();
        amqp_bytes_t message_bytes;
        message_bytes.len = payload.size();
        message_bytes.bytes = (void*)payload.data();
        int pub_status = amqp_basic_publish(
            conn,
            1,
            amqp_empty_bytes /* default exchange */, // ""
            amqp_cstring_bytes(queue_name.c_str()) /* routing key == queue name */,
            0 /* mandatory */, 0 /* immediate */,
            &props, message_bytes);
        if (pub_status != AMQP_STATUS_OK) {
            // minimal backoff on error, remain silent otherwise
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    };

    auto make_now_iso8601_us = []() -> std::string {
        using namespace std::chrono;
        auto now = time_point_cast<microseconds>(system_clock::now());
        auto secs = time_point_cast<seconds>(now);
        auto us = duration_cast<microseconds>(now - secs).count();
        std::time_t tt = system_clock::to_time_t(secs);
        std::tm tm_utc{};
        #if defined(_WIN32)
        gmtime_s(&tm_utc, &tt);
        #else
        gmtime_r(&tt, &tm_utc);
        #endif
        std::ostringstream oss;
        oss << std::put_time(&tm_utc, "%Y-%m-%dT%H:%M:%S");
        oss << '.' << std::setw(6) << std::setfill('0') << us << 'Z';
        return oss.str();
    };

    auto is_number_array = [](const json& v) -> bool {
        if (!v.is_array() || v.empty()) return false;
        for (const auto& e : v) {
            if (!e.is_number()) return false;
        }
        return true;
    };

    // Try to find a numeric array field to treat as "positions"
    auto find_positions_key = [&](const json& obj) -> std::string {
        static const char* candidates[] = {"positions", "joints", "joint_positions", "angles"};
        for (auto* k : candidates) {
            if (obj.contains(k) && is_number_array(obj[k])) return k;
        }
        for (auto it = obj.begin(); it != obj.end(); ++it) {
            if (is_number_array(it.value())) return it.key();
        }
        return std::string();
    };

    if (mode == "user") {
        // Initialize with the first sample's positions (if found), otherwise empty
        json base = arr[0];
        std::string pos_key = find_positions_key(base);
        std::vector<double> positions;
        if (!pos_key.empty()) {
            for (const auto& v : base[pos_key]) positions.push_back(v.get<double>());
        }

        std::string line;
        // Interactive loop: read lines like "1 : 360" (1-based index, degrees)
        while (std::getline(std::cin, line)) {
            // trim and skip empty
            if (line.empty()) continue;

            // allow commands to quit
            if (line == "q" || line == "quit" || line == "exit") {
                break;
            }
            if(line == "bend"){
                json msg;
                msg["bend"] = 1;
                publish_json(msg);
            } else if(line.substr(0,8) == "variant:"){
                std::string variant_value = line.substr(8);
                json msg;
                msg["variant"] = std::stoi(variant_value);
                publish_json(msg);
            } else {

                // Parse: idx : degrees
                std::istringstream iss(line);
                int idx = -1;
                char colon = 0;
                double deg = 0.0;
                if ((iss >> idx) && (iss >> colon) && colon == ':' && (iss >> deg)) {
                    // 1-based to 0-based
                    int i = idx - 1;
                    double rad = deg * kPi / 180.0;
                    if (i >= 0) {
                        if ((size_t)i >= positions.size()) positions.resize(i + 1, 0.0);
                        positions[i] = rad;

                        // Build message: clone base, place positions, update timestamp
                        json msg = base;
                        if (!pos_key.empty()) {
                            msg[pos_key] = positions;
                        } else {
                            msg["positions"] = positions;
                        }
                        msg["timestampUtc"] = make_now_iso8601_us();
                        msg["source"] = "user";
                        publish_json(msg);
                    }
                }
            }
        }

        // Exit user mode
        // Cleanup and close connection
        die_on_amqp_error(amqp_channel_close(conn, 1, AMQP_REPLY_SUCCESS), "Closing channel");
        die_on_amqp_error(amqp_connection_close(conn, AMQP_REPLY_SUCCESS), "Closing connection");
        amqp_destroy_connection(conn);
        return 0;
    }

    // Automatic mode: timed loop, silent
    for (;;) {
        for (size_t i = 0; i < N; ++i) {
            const auto& item = arr[i];
            publish_json(item);

            // Compute sleep until next message according to recording deltas
            if (N > 1) {
                size_t j = (i + 1) % N;
                long long delta_us = 5000; // default
                if (total_span > 0) {
                    if (j > i) {
                        delta_us = ts_us[j] - ts_us[i];
                    } else {
                        // wrap-around: add total recording span
                        delta_us = (ts_us[j] - ts_us[i]) + total_span;
                    }
                    if (delta_us < 0) delta_us = 0; // guard
                }
                if (delta_us > 0) {
                    std::this_thread::sleep_for(std::chrono::microseconds(delta_us));
                }
            }
        }
        // tiny gap between loops
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }

    // Unreachable
}