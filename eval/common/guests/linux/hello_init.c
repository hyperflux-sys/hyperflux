// SPDX-License-Identifier: Apache-2.0
//
// Minimal Linux init used by the memory-overhead harness.
// It prints a single readiness marker, then stays idle so the host can sample
// the VMM process after boot without measuring a busy workload.

#define _GNU_SOURCE

#include <errno.h>
#include <signal.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

#ifndef LINUX_REBOOT_MAGIC1
#define LINUX_REBOOT_MAGIC1 0xfee1dead
#endif
#ifndef LINUX_REBOOT_MAGIC2
#define LINUX_REBOOT_MAGIC2 672274793
#endif
#ifndef LINUX_REBOOT_CMD_POWER_OFF
#define LINUX_REBOOT_CMD_POWER_OFF 0x4321fedc
#endif

static volatile sig_atomic_t stop_requested;

static void handle_signal(int signo)
{
    (void)signo;
    stop_requested = 1;
}

static void write_all(int fd, const char *buf, size_t len)
{
    while (len > 0) {
        ssize_t n = write(fd, buf, len);
        if (n > 0) {
            buf += (size_t)n;
            len -= (size_t)n;
            continue;
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        break;
    }
}

int main(void)
{
    const char msg[] = "MEM_OVERHEAD_HELLO linux-init\n";
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_signal;
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);

    write_all(STDOUT_FILENO, msg, sizeof(msg) - 1);

    while (!stop_requested) {
        struct timespec ts = {
            .tv_sec = 60,
            .tv_nsec = 0,
        };
        while (nanosleep(&ts, &ts) != 0 && errno == EINTR && !stop_requested) {
        }
    }

    sync();
    syscall(SYS_reboot, LINUX_REBOOT_MAGIC1, LINUX_REBOOT_MAGIC2,
            LINUX_REBOOT_CMD_POWER_OFF, NULL);
    return 0;
}
