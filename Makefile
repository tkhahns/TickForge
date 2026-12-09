# TickForge. `make` builds everything, `make test` runs the self-checking gates.
#
#   wire_test        wire format round-trip, generator invariants, order-map property test   (step 1)
#   bench_decode     single-thread decode + L2 apply cost with a per-message histogram        (step 2)
#   dump_book        inputs for tools/verify_book.py, the independent Python book rebuild     (step 2)
#   feed_sim         MoldUDP64/ITCH multicast publisher: re-request server, snapshots, faults (step 3)
#   feed_handler     epoll + recvmmsg -> SPSC ring -> sequencer -> L2 book -> tick store      (steps 3-5, 8)
#   bench_ring       reader -> SPSC packet ring -> processor, two threads, no sockets         (step 4)
#   seq_test         sequencer against loss, reorder, duplicates, tail loss, lost replies     (step 5)
#   gateway_test     SoupBinTCP session: login, heartbeats, kill + freeze, exactly-once       (step 6)
#   tick_store_test  mmap columnar store write + read-back checksum                           (step 8)
#
#   make tsan / make asan    sanitizer builds into build-tsan/ and build-asan/
CXX      ?= g++
BUILD    ?= build
OPT      ?= -O3 -march=native
CXXFLAGS ?= $(OPT) -std=c++20 -Wall -Wextra -Wshadow -pthread -Iinclude
PYTHON   ?= python3
TMP      ?= /tmp/tf

NAMES := wire_test bench_decode dump_book feed_sim feed_handler bench_ring seq_test gateway_test tick_store_test
BIN   := $(addprefix $(BUILD)/,$(NAMES))
HDRS  := $(wildcard include/tf/*.hpp)

all: $(BIN)

$(BUILD)/%: src/%.cpp $(HDRS)
	@mkdir -p $(BUILD)
	$(CXX) $(CXXFLAGS) $< -o $@

# Self-checking pieces only. The network pair is run with tools/run_pair.sh.
test: all
	$(BUILD)/wire_test
	$(BUILD)/seq_test
	$(BUILD)/gateway_test --quiet
	$(BUILD)/tick_store_test $(TMP)/ticks-test --rows 2000000
	$(BUILD)/bench_ring --msgs 2000000 --live 50000 --secs 2
	mkdir -p $(TMP)/dump && $(BUILD)/dump_book $(TMP)/dump --msgs 1000000 --live 50000 && $(PYTHON) tools/verify_book.py $(TMP)/dump
	$(BUILD)/bench_decode --msgs 2000000 --live 100000 --passes 1

tsan:
	$(MAKE) BUILD=build-tsan OPT="-O1 -g -fsanitize=thread -fno-omit-frame-pointer" all

asan:
	$(MAKE) BUILD=build-asan OPT="-O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer -fno-sanitize-recover=undefined" all

clean:
	rm -rf build build-tsan build-asan

.PHONY: all test tsan asan clean
