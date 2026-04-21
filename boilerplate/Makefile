CC := gcc
CFLAGS := -Wall -Wextra -O2 -pthread
CI_BINS := engine cpu_hog memory_hog io_pulse

.PHONY: ci clean

ci: $(CI_BINS)
	@printf 'CI build OK\n'
	@./engine 2>&1 | grep -q "Usage:" && printf 'engine usage check OK\n' || (printf 'engine usage check FAILED\n' && exit 1)

engine: ../engine.c ../monitor_ioctl.h
	$(CC) $(CFLAGS) -o $@ ../engine.c

cpu_hog: ../cpu_hog.c
	$(CC) $(CFLAGS) -o $@ ../cpu_hog.c

memory_hog: ../memory_hog.c
	$(CC) $(CFLAGS) -o $@ ../memory_hog.c

io_pulse: ../io_pulse.c
	$(CC) $(CFLAGS) -o $@ ../io_pulse.c

clean:
	rm -f $(CI_BINS)
