CC      ?= gcc
CFLAGS  ?= -std=gnu11 -O2 -g -Wall -Wextra
LDLIBS  := -pthread
SRC     := $(wildcard src/*.c)
HDR     := $(wildcard src/*.h)

all: proxy

proxy: $(SRC) $(HDR)
	$(CC) $(CFLAGS) $(SRC) -o $@ $(LDLIBS)

# сборка с ThreadSanitizer
tsan: $(SRC) $(HDR)
	$(CC) -std=gnu11 -O1 -fsanitize=thread -g -Wall -Wextra $(SRC) -o proxy-tsan -pthread

# сборка без оптимизаций для Valgrind
debug: $(SRC) $(HDR)
	$(CC) -std=gnu11 -O0 -g -Wall -Wextra $(SRC) -o proxy-debug -pthread

clean:
	rm -f proxy proxy-tsan proxy-debug

.PHONY: all tsan debug clean
