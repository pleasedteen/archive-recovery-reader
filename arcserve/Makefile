CXX      ?= g++
CXXFLAGS ?= -std=c++17 -O2 -g -Wall -Wextra -Wpedantic
LDLIBS   ?=

OBJS = src/common.o src/parser.o
BINS = arc

all: $(BINS)

arc: src/main.cpp $(OBJS) src/server.cpp src/ingest.cpp src/read.cpp src/gen.cpp
	$(CXX) $(CXXFLAGS) -o $@ src/main.cpp $(OBJS) src/server.cpp src/ingest.cpp src/read.cpp src/gen.cpp $(LDLIBS)
src/%.o: src/%.cpp src/%.h
	$(CXX) $(CXXFLAGS) -c -o $@ $<

clean:
	rm -f $(OBJS) $(BINS)

.PHONY: all clean
