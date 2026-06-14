CXX ?= c++
CXXFLAGS ?= -std=c++17 -Wall -Wextra -Wpedantic -O2 -pthread -Iinclude
LDFLAGS ?= -pthread

BUILD_DIR := build
BIN_DIR := bin
COMMON_SRC := src/logger.cpp src/metrics.cpp src/net_utils.cpp

.PHONY: all clean test

all: $(BIN_DIR)/netpulse_server $(BIN_DIR)/netpulse_client $(BIN_DIR)/netpulse_discovery

$(BIN_DIR):
	mkdir -p $(BIN_DIR)

$(BUILD_DIR):
	mkdir -p $(BUILD_DIR)

$(BIN_DIR)/netpulse_server: $(COMMON_SRC) src/server.cpp | $(BIN_DIR) $(BUILD_DIR)
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

$(BIN_DIR)/netpulse_client: src/logger.cpp src/net_utils.cpp src/client.cpp | $(BIN_DIR) $(BUILD_DIR)
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

$(BIN_DIR)/netpulse_discovery: src/net_utils.cpp src/discovery.cpp | $(BIN_DIR) $(BUILD_DIR)
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

test: all
	./tests/simulate_clients.sh

clean:
	rm -rf $(BUILD_DIR) $(BIN_DIR)
