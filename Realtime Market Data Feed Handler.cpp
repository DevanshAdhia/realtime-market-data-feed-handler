#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <netinet/in.h>
#include <nlohmann/json.hpp>
#include <queue>
#include <regex>
#include <sstream>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

using namespace std::chrono_literals;
using json = nlohmann::json;

// Thread-safe queue used to move market messages between the TCP server and consumer threads.
template <typename T>
class ThreadSafeQueue {
public:
    template <typename U>
    void push(U&& value) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            queue_.push(std::forward<U>(value));
        }
        condition_.notify_one();
    }

    template <typename... Args>
    void emplace(Args&&... args) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            queue_.emplace(std::forward<Args>(args)...);
        }
        condition_.notify_one();
    }

    bool pop(T& value) {
        std::unique_lock<std::mutex> lock(mutex_);
        condition_.wait(lock, [this] { return shutdown_ || !queue_.empty(); });
        if (shutdown_ && queue_.empty()) {
            return false;
        }
        value = std::move(queue_.front());
        queue_.pop();
        return true;
    }

    void shutdown() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            shutdown_ = true;
        }
        condition_.notify_all();
    }

    size_t size() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return queue_.size();
    }

private:
    std::queue<T> queue_;
    mutable std::mutex mutex_;
    std::condition_variable condition_;
    bool shutdown_ = false;
};

// Thread-safe logger that timestamps all important events.
class Logger {
public:
    void log(const std::string& message) {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto now = std::chrono::system_clock::now();
        const auto time = std::chrono::system_clock::to_time_t(now);
        std::ostringstream stream;
        stream << "[" << std::put_time(std::localtime(&time), "%Y-%m-%d %H:%M:%S") << "] " << message;
        std::cout << stream.str() << std::endl;
    }

private:
    std::mutex mutex_;
};

// Live performance statistics updated by worker threads and printed periodically.
class PerformanceStats {
public:
    void start() {
        running_.store(true, std::memory_order_release);
        monitorThread_ = std::thread([this] {
            while (running_.load(std::memory_order_acquire)) {
                std::this_thread::sleep_for(500ms);
                printSnapshot();
            }
        });
    }

    void stop() {
        running_.store(false, std::memory_order_release);
        if (monitorThread_.joinable()) {
            monitorThread_.join();
        }
    }

    void recordReceived() {
        ++received_;
    }

    void recordProcessed(double latencyMs) {
        ++processed_;
        totalLatencyMs_.fetch_add(static_cast<long long>(latencyMs * 1000.0), std::memory_order_relaxed);
    }

    void recordRejected() {
        ++rejected_;
    }

    void setQueueSize(size_t queueSize) {
        queueSize_.store(queueSize, std::memory_order_release);
    }

    void printFinal() const {
        const auto elapsedSeconds = std::max(1.0, elapsedSecondsSinceStart());
        const auto processedPerSecond = processed_.load(std::memory_order_relaxed) / elapsedSeconds;
        const auto avgLatencyMs = processed_.load(std::memory_order_relaxed) > 0
            ? static_cast<double>(totalLatencyMs_.load(std::memory_order_relaxed)) / processed_.load(std::memory_order_relaxed) / 1000.0
            : 0.0;

        std::cout << "\nFinal Statistics" << std::endl;
        std::cout << "- Messages received: " << received_.load(std::memory_order_relaxed) << std::endl;
        std::cout << "- Messages processed: " << processed_.load(std::memory_order_relaxed) << std::endl;
        std::cout << "- Messages rejected: " << rejected_.load(std::memory_order_relaxed) << std::endl;
        std::cout << "- Queue size: " << queueSize_.load(std::memory_order_relaxed) << std::endl;
        std::cout << "- Messages/sec: " << processedPerSecond << std::endl;
        std::cout << "- Average processing latency: " << avgLatencyMs << " ms" << std::endl;
    }

private:
    void printSnapshot() const {
        const auto elapsedSeconds = std::max(1.0, elapsedSecondsSinceStart());
        const auto processedPerSecond = processed_.load(std::memory_order_relaxed) / elapsedSeconds;
        const auto avgLatencyMs = processed_.load(std::memory_order_relaxed) > 0
            ? static_cast<double>(totalLatencyMs_.load(std::memory_order_relaxed)) / processed_.load(std::memory_order_relaxed) / 1000.0
            : 0.0;

        std::cout << "[stats] received=" << received_.load(std::memory_order_relaxed)
                  << " processed=" << processed_.load(std::memory_order_relaxed)
                  << " rejected=" << rejected_.load(std::memory_order_relaxed)
                  << " queue=" << queueSize_.load(std::memory_order_relaxed)
                  << " mps=" << processedPerSecond
                  << " avg_latency_ms=" << avgLatencyMs << std::endl;
    }

    double elapsedSecondsSinceStart() const {
        const auto elapsed = std::chrono::steady_clock::now() - startTime_;
        return std::chrono::duration<double>(elapsed).count();
    }

    std::chrono::steady_clock::time_point startTime_ = std::chrono::steady_clock::now();
    std::atomic<bool> running_{false};
    std::atomic<uint64_t> received_{0};
    std::atomic<uint64_t> processed_{0};
    std::atomic<uint64_t> rejected_{0};
    std::atomic<long long> totalLatencyMs_{0};
    std::atomic<size_t> queueSize_{0};
    std::thread monitorThread_;
};

struct MarketUpdate {
    uint64_t sequence = 0;
    std::string symbol;
    double price = 0.0;
    int volume = 0;
    std::string timestamp;
};

struct IncomingMessage {
    IncomingMessage() = default;
    IncomingMessage(std::string payloadValue, std::chrono::steady_clock::time_point receivedAtValue)
        : payload(std::move(payloadValue)), receivedAt(receivedAtValue) {}

    std::string payload;
    std::chrono::steady_clock::time_point receivedAt;
};

// The JSON parser now uses nlohmann/json instead of regex-based extraction.
class MarketDataParser {
public:
    static bool parse(const std::string& raw, MarketUpdate& update, std::string& error) {
        if (raw.empty()) {
            error = "empty message";
            return false;
        }

        try {
            const json payload = json::parse(raw);
            if (!payload.is_object()) {
                error = "top-level JSON must be an object";
                return false;
            }

            if (!payload.contains("symbol") || !payload.at("symbol").is_string()) {
                error = "symbol must be a non-empty string";
                return false;
            }
            update.symbol = payload.at("symbol").get<std::string>();
            if (update.symbol.empty()) {
                error = "symbol must be non-empty";
                return false;
            }

            if (!payload.contains("price") || !payload.at("price").is_number()) {
                error = "price must be numeric";
                return false;
            }
            update.price = payload.at("price").get<double>();
            if (update.price <= 0.0) {
                error = "price must be greater than zero";
                return false;
            }

            if (!payload.contains("volume") || !payload.at("volume").is_number()) {
                error = "volume must be numeric";
                return false;
            }
            update.volume = payload.at("volume").get<int>();
            if (update.volume <= 0) {
                error = "volume must be greater than zero";
                return false;
            }

            if (!payload.contains("timestamp") || !payload.at("timestamp").is_string()) {
                error = "timestamp must be a string";
                return false;
            }
            update.timestamp = payload.at("timestamp").get<std::string>();
            if (!isValidTimestamp(update.timestamp)) {
                error = "timestamp is invalid";
                return false;
            }

            if (payload.contains("sequence") && payload.at("sequence").is_number_integer()) {
                update.sequence = payload.at("sequence").get<uint64_t>();
            } else {
                update.sequence = nextSequence();
            }

            return true;
        } catch (const json::parse_error& ex) {
            error = std::string("invalid JSON: ") + ex.what();
            return false;
        } catch (const std::exception& ex) {
            error = std::string("parsing failed: ") + ex.what();
            return false;
        }
    }

private:
    static bool isValidTimestamp(const std::string& timestamp) {
        static const std::regex pattern(R"(^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$)" );
        if (!std::regex_match(timestamp, pattern)) {
            return false;
        }

        std::tm tm{};
        std::istringstream stream(timestamp);
        stream >> std::get_time(&tm, "%Y-%m-%dT%H:%M:%SZ");
        return !stream.fail();
    }

    static uint64_t nextSequence() {
        static std::atomic<uint64_t> counter{1};
        return counter.fetch_add(1, std::memory_order_relaxed);
    }
};

class TcpMarketFeedService {
public:
    TcpMarketFeedService(ThreadSafeQueue<IncomingMessage>& incomingQueue, Logger& logger)
        : incomingQueue_(incomingQueue), logger_(logger) {}

    void start(int port = 5555) {
        port_ = port;
        running_.store(true, std::memory_order_release);
        serverThread_ = std::thread([this, port] { runServer(port); });
    }

    void publish(const std::string& payload) {
        constexpr int retries = 3;
        for (int attempt = 1; attempt <= retries; ++attempt) {
            int clientSocket = socket(AF_INET, SOCK_STREAM, 0);
            if (clientSocket < 0) {
                logger_.log("Socket creation failed while publishing a market message.");
                return;
            }

            sockaddr_in serverAddress{};
            serverAddress.sin_family = AF_INET;
            serverAddress.sin_port = htons(port_);
            inet_pton(AF_INET, "127.0.0.1", &serverAddress.sin_addr);

            if (connect(clientSocket, reinterpret_cast<sockaddr*>(&serverAddress), sizeof(serverAddress)) >= 0) {
                const std::string framedPayload = payload + "\n";
                send(clientSocket, framedPayload.c_str(), framedPayload.size(), 0);
                close(clientSocket);
                logger_.log("Published market message to feed server.");
                return;
            }

            close(clientSocket);
            logger_.log("Connection attempt " + std::to_string(attempt) + " failed; retrying...");
            if (attempt < retries) {
                std::this_thread::sleep_for(200ms);
            }
        }

        logger_.log("Failed to connect to feed server after retries.");
    }

    void stop() {
        running_.store(false, std::memory_order_release);
        if (serverSocket_ >= 0) {
            shutdown(serverSocket_, SHUT_RDWR);
            close(serverSocket_);
            serverSocket_ = -1;
        }
        if (serverThread_.joinable()) {
            serverThread_.join();
        }
    }

private:
    void runServer(int port) {
        serverSocket_ = socket(AF_INET, SOCK_STREAM, 0);
        if (serverSocket_ < 0) {
            logger_.log("Socket creation failed for TCP feed listener.");
            return;
        }

        int opt = 1;
        setsockopt(serverSocket_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = INADDR_ANY;
        address.sin_port = htons(port);

        if (bind(serverSocket_, reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0) {
            logger_.log("Bind failed on port " + std::to_string(port) + ".");
            close(serverSocket_);
            serverSocket_ = -1;
            return;
        }

        if (listen(serverSocket_, 5) < 0) {
            logger_.log("Listen failed on port " + std::to_string(port) + ".");
            close(serverSocket_);
            serverSocket_ = -1;
            return;
        }

        logger_.log("TCP feed server listening on port " + std::to_string(port) + ".");

        while (running_.load(std::memory_order_acquire)) {
            sockaddr_in clientAddress{};
            socklen_t clientLength = sizeof(clientAddress);
            int clientSocket = accept(serverSocket_, reinterpret_cast<sockaddr*>(&clientAddress), &clientLength);
            if (clientSocket < 0) {
                if (!running_.load(std::memory_order_acquire)) {
                    break;
                }
                logger_.log("Accept failed while waiting for client connections.");
                continue;
            }

            logger_.log("Client connected to market feed server.");
            char buffer[2048];
            std::string accumulated;
            while (running_.load(std::memory_order_acquire)) {
                const ssize_t bytesRead = recv(clientSocket, buffer, sizeof(buffer) - 1, 0);
                if (bytesRead <= 0) {
                    logger_.log("Client disconnected from market feed server.");
                    break;
                }

                buffer[bytesRead] = '\0';
                accumulated.append(buffer, bytesRead);
                while (true) {
                    const auto newlinePos = accumulated.find('\n');
                    if (newlinePos == std::string::npos) {
                        break;
                    }

                    std::string message = accumulated.substr(0, newlinePos);
                    accumulated.erase(0, newlinePos + 1);
                    if (message.empty()) {
                        logger_.log("Received empty message from client.");
                        continue;
                    }

                    incomingQueue_.emplace(std::move(message), std::chrono::steady_clock::now());
                }
            }

            close(clientSocket);
        }

        if (serverSocket_ >= 0) {
            close(serverSocket_);
            serverSocket_ = -1;
        }
    }

    ThreadSafeQueue<IncomingMessage>& incomingQueue_;
    Logger& logger_;
    std::thread serverThread_;
    std::atomic<bool> running_{false};
    int serverSocket_ = -1;
    int port_ = 5555;
};

std::string normalize(const MarketUpdate& update) {
    std::ostringstream stream;
    stream << "[normalized] seq=" << update.sequence << " " << update.symbol
           << " | price=" << std::fixed << std::setprecision(2) << update.price
           << " | volume=" << update.volume << " | ts=" << update.timestamp;
    return stream.str();
}

int main() {
    Logger logger;
    PerformanceStats stats;
    ThreadSafeQueue<IncomingMessage> incomingQueue;

    // Start the feed service and monitoring threads.
    TcpMarketFeedService feedService(incomingQueue, logger);
    feedService.start(5555);
    stats.start();

    // Multiple consumer threads process incoming market messages concurrently.
    std::vector<std::thread> consumers;
    for (int consumerId = 0; consumerId < 4; ++consumerId) {
        consumers.emplace_back([&, consumerId] {
            while (true) {
                IncomingMessage incoming;
                if (!incomingQueue.pop(incoming)) {
                    break;
                }

                stats.recordReceived();
                stats.setQueueSize(incomingQueue.size());

                const auto processingStart = std::chrono::steady_clock::now();
                MarketUpdate update;
                std::string error;
                if (!MarketDataParser::parse(incoming.payload, update, error)) {
                    stats.recordRejected();
                    logger.log("Consumer " + std::to_string(consumerId) + " rejected invalid message: " + incoming.payload + " | reason: " + error);
                    continue;
                }

                const auto elapsedMs = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - processingStart).count();
                stats.recordProcessed(elapsedMs);
                std::cout << normalize(update) << std::endl;
                logger.log("Consumer " + std::to_string(consumerId) + " processed seq=" + std::to_string(update.sequence));
            }
        });
    }

    // Producers simulate multiple market data sources.
    std::vector<std::thread> producers;
    std::vector<std::string> sources = {"NYSE", "NASDAQ", "CME"};
    for (std::size_t index = 0; index < sources.size(); ++index) {
        const std::string& source = sources[index];
        producers.emplace_back([&, source, index] {
            for (int i = 1; i <= 3; ++i) {
                std::ostringstream payload;
                payload << R"({"sequence":)" << (index * 100 + i)
                        << R"(,"symbol":")" << source
                        << R"(","price":)" << (100.0 + i * 2.5)
                        << R"(,"volume":)" << (1000 + i * 125)
                        << R"(,"timestamp":"2026-07-05T10:)" << (10 + i)
                        << R"(:00Z"})";

                feedService.publish(payload.str());
                std::this_thread::sleep_for(200ms);
            }
        });
    }

    for (auto& producer : producers) {
        producer.join();
    }

    std::this_thread::sleep_for(1s);
    incomingQueue.shutdown();
    feedService.stop();

    for (auto& consumer : consumers) {
        consumer.join();
    }

    stats.stop();
    stats.printFinal();
    logger.log("Graceful shutdown complete.");

    return 0;
}
