CC       = gcc
CXX      = g++
CFLAGS   = -std=c99 -Wall -Wextra
CXXFLAGS = -std=c++11 -Wall -Wextra
LDFLAGS  = -lrt -lpthread
SRC      = src

all: newdispatcher processor ingester reporter

newdispatcher: $(SRC)/newdispatcher.cpp
	$(CXX) $(CXXFLAGS) -o $@ $^ $(LDFLAGS)

processor: $(SRC)/processor.cpp
	$(CXX) $(CXXFLAGS) -o $@ $^ $(LDFLAGS)

ingester: $(SRC)/ingester.c
	$(CC) $(CFLAGS) -o $@ $^ -lrt

reporter: $(SRC)/reporter.c
	$(CC) $(CFLAGS) -o $@ $^ -lrt

clean:
	rm -f newdispatcher processor ingester reporter dispatcher.pid
	rm -f /tmp/pipeline_fifo
	rm -f /dev/shm/pipeline_shm /dev/shm/sem.pipeline_shm_sem

.PHONY: all clean
