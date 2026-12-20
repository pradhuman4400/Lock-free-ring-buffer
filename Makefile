CXX      ?= g++
CXXFLAGS ?= -std=c++20 -O3 -march=native -Wall -Wextra -Wpedantic -Wshadow -Wconversion -pthread
INCLUDES := -Iinclude
BUILD    := build

ifeq ($(OS),Windows_NT)
  EXE     := .exe
  LDFLAGS :=
  MKDIR   := if not exist $(BUILD) mkdir $(BUILD)
  RM      := if exist $(BUILD) rmdir /s /q $(BUILD)
else
  EXE     :=
  LDFLAGS := -lrt
  MKDIR   := mkdir -p $(BUILD)
  RM      := rm -rf $(BUILD)
endif

TARGETS := $(BUILD)/test_queues$(EXE) \
           $(BUILD)/bench_queues$(EXE) \
           $(BUILD)/telemetry_pipeline$(EXE) \
           $(BUILD)/shm_pipeline$(EXE)

HEADERS := $(wildcard include/*.hpp)

.PHONY: all test bench pipeline shm clean

all: $(TARGETS)

$(BUILD):
	$(MKDIR)

$(BUILD)/test_queues$(EXE): tests/test_queues.cpp $(HEADERS) | $(BUILD)
	$(CXX) $(CXXFLAGS) $(INCLUDES) $< -o $@ $(LDFLAGS)

$(BUILD)/bench_queues$(EXE): bench/bench_queues.cpp $(HEADERS) | $(BUILD)
	$(CXX) $(CXXFLAGS) $(INCLUDES) $< -o $@ $(LDFLAGS)

$(BUILD)/telemetry_pipeline$(EXE): src/telemetry_pipeline.cpp $(HEADERS) | $(BUILD)
	$(CXX) $(CXXFLAGS) $(INCLUDES) $< -o $@ $(LDFLAGS)

$(BUILD)/shm_pipeline$(EXE): src/shm_pipeline.cpp $(HEADERS) | $(BUILD)
	$(CXX) $(CXXFLAGS) $(INCLUDES) $< -o $@ $(LDFLAGS)

test: $(BUILD)/test_queues$(EXE)
	./$(BUILD)/test_queues$(EXE)

bench: $(BUILD)/bench_queues$(EXE)
	./$(BUILD)/bench_queues$(EXE)

pipeline: $(BUILD)/telemetry_pipeline$(EXE)
	./$(BUILD)/telemetry_pipeline$(EXE) --compare

shm: $(BUILD)/shm_pipeline$(EXE)
	./$(BUILD)/shm_pipeline$(EXE) --role selftest

clean:
	$(RM)
