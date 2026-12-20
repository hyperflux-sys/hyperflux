// SPDX-License-Identifier: GPL-2.0-only
/*
 * A killed process must not leave its kFlux waiters parked.
 *
 * A child parks one thread per CPU in KFLUX_IOC_START. In the "signalled"
 * case every waiter first takes a SIGUSR1 and resleeps, as a Fluxion vCPU
 * thread does after a shutdown nudge. The child is then killed with SIGKILL
 * and must be reaped within two seconds; a stranded waiter would leave it a
 * zombie and keep the module in use. On failure the probe releases the
 * waiters with KFLUX_IOC_ABORT_PARK so the host is left usable.
 *
 * Needs a loaded kflux (TEST_MODE, or run as root) and the CPUs named.
 * Build: cc -O2 -Wall -Wextra -pthread -I.. killed_waiter.c -o killed_waiter
 * Run:   ./killed_waiter 1 2 3
 */
#define _GNU_SOURCE
#define __user
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
#include "kflux.h"

#define MAX_WAITERS 16

static int ncpus, cpus[MAX_WAITERS], report[2], kflux_fd;

static void fail(const char *reason)
{
  fprintf(stderr, "FAIL: %s (%s)\n", reason, strerror(errno));
  exit(1);
}

static void on_sigusr1(int sig) { (void)sig; }

static void *waiter(void *arg)
{
  int cpu = *(int *)arg;
  cpu_set_t mask;
  pid_t tid = syscall(SYS_gettid);

  CPU_ZERO(&mask);
  CPU_SET(cpu, &mask);
  if (sched_setaffinity(0, sizeof(mask), &mask) ||
      write(report[1], &tid, sizeof(tid)) != sizeof(tid))
    _exit(2);
  /* Waits for an exact grant that never comes. */
  for (;;)
    ioctl(kflux_fd, KFLUX_IOC_START);
  return NULL;
}

static pid_t start_child(pid_t *tids)
{
  pid_t child;

  if (pipe(report))
    fail("pipe");
  child = fork();
  if (child < 0)
    fail("fork");
  if (child == 0) {
    pthread_t thread;
    struct sigaction action = { .sa_handler = on_sigusr1 };

    sigaction(SIGUSR1, &action, NULL);
    kflux_fd = open("/dev/kflux", O_RDWR);
    if (kflux_fd < 0)
      _exit(2);
    for (int i = 0; i < ncpus; i++)
      if (pthread_create(&thread, NULL, waiter, &cpus[i]))
        _exit(2);
    for (;;)
      pause();
  }
  close(report[1]);
  for (int i = 0; i < ncpus; i++)
    if (read(report[0], &tids[i], sizeof(tids[i])) != sizeof(tids[i]))
      fail("waiter did not start");
  close(report[0]);
  return child;
}

static void wait_parked(int fd, const pid_t *tids)
{
  for (int i = 0; i < ncpus; i++)
    for (int tries = 0; ioctl(fd, KFLUX_IOC_IS_PARKED, tids[i]) != 1; tries++) {
      if (tries > 2000)
        fail("waiter never parked");
      usleep(1000);
    }
}

static int reaped_within(pid_t child, int ms)
{
  for (int waited = 0; waited < ms; waited++) {
    if (waitpid(child, NULL, WNOHANG) == child)
      return 1;
    usleep(1000);
  }
  return 0;
}

static int run_case(int fd, int signalled)
{
  pid_t tids[MAX_WAITERS];
  pid_t child = start_child(tids);

  wait_parked(fd, tids);
  if (signalled) {
    for (int i = 0; i < ncpus; i++)
      if (syscall(SYS_tgkill, child, tids[i], SIGUSR1))
        fail("tgkill");
    usleep(20000);
    wait_parked(fd, tids);
  }
  kill(child, SIGKILL);
  if (reaped_within(child, 2000)) {
    printf("PROBE PASS: %s waiters released by SIGKILL\n",
           signalled ? "signalled" : "parked");
    return 0;
  }
  fprintf(stderr, "FAIL: %s waiters still parked after SIGKILL\n",
          signalled ? "signalled" : "parked");
  for (int i = 0; i < ncpus; i++)
    ioctl(fd, KFLUX_IOC_ABORT_PARK, tids[i]);
  waitpid(child, NULL, 0);
  return 1;
}

int main(int argc, char **argv)
{
  int fd, failed;

  ncpus = argc - 1;
  if (ncpus < 1 || ncpus > MAX_WAITERS)
    fail("name 1 to 16 CPUs");
  for (int i = 0; i < ncpus; i++)
    cpus[i] = atoi(argv[i + 1]);
  setbuf(stdout, NULL);
  fd = open("/dev/kflux", O_RDWR);
  if (fd < 0 || ioctl(fd, KFLUX_IOC_GET_API_VER) != KFLUX_API_VERSION)
    fail("open or ABI");
  failed = run_case(fd, 0) | run_case(fd, 1);
  close(fd);
  return failed;
}
