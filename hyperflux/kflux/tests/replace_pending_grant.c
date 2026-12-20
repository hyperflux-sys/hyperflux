// SPDX-License-Identifier: GPL-2.0-only
/*
 * Regression for replacing a not-yet-parked task's grant across target cores.
 * Run on an isolated test machine with CPUs 0..3 online and kflux loaded.
 * Build: cc -O2 -Wall -Wextra -pthread -I.. replace_pending_grant.c -o replace_pending_grant
 * Run: ./replace_pending_grant [notify]
 * Without notify, publication must be observed through cpuidle polling.
 */
#define _GNU_SOURCE
#define __user
#include <fcntl.h>
#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/ioctl.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <unistd.h>
#include "kflux.h"

static int fd, notify;
static atomic_int tid, enter;
static struct kflux_shm_core *slots;

static void fail(const char *reason)
{
  fprintf(stderr, "FAIL: %s\n", reason);
  exit(1);
}

static void pin(int cpu)
{
  cpu_set_t mask;
  CPU_ZERO(&mask);
  CPU_SET(cpu, &mask);
  if (sched_setaffinity(0, sizeof(mask), &mask))
    fail("affinity");
}

static void *worker(void *unused)
{
  (void)unused;
  pin(1);
  atomic_store(&tid, syscall(SYS_gettid));
  while (!atomic_load(&enter))
    usleep(100);
  if (ioctl(fd, KFLUX_IOC_START) != 2 || sched_getcpu() != 2)
    fail("replacement grant did not resume on CPU 2");
  return NULL;
}

static unsigned int activate(int core)
{
  struct kflux_shm_core *slot = &slots[core];
  unsigned int gen = __atomic_load_n(&slot->gen, __ATOMIC_ACQUIRE) + 1;
  unsigned long mask = 1UL << core;
  struct kflux_intr_req req = { .len = sizeof(mask), .mask = &mask };

  slot->vcpu_tid = atomic_load(&tid);
  slot->action = KFLUX_ACT_ACTIVATE;
  __atomic_store_n(&slot->gen, gen, __ATOMIC_RELEASE);
  if (notify && ioctl(fd, KFLUX_IOC_INTR, &req))
    fail("notify");
  while (__atomic_load_n(&slot->last_gen, __ATOMIC_ACQUIRE) != gen)
    usleep(100);
  if (slot->status != KFLUX_STATUS_PENDING_WAITER)
    fail("expected a pending grant before START");
  return gen;
}

int main(int argc, char **argv)
{
  (void)argv;
  notify = argc > 1;
  setbuf(stdout, NULL);
  alarm(30);
  pin(0);
  fd = open("/dev/kflux", O_RDWR);
  if (fd < 0 || ioctl(fd, KFLUX_IOC_GET_API_VER) != KFLUX_API_VERSION)
    fail("open or ABI");
  slots = mmap(NULL, KFLUX_MAX_CORES * sizeof(*slots), PROT_READ | PROT_WRITE,
               MAP_SHARED, fd, 0);
  if (slots == MAP_FAILED)
    fail("mmap");

  for (int i = 0; i < 100; i++) {
    pthread_t thread;
    atomic_store(&tid, 0);
    atomic_store(&enter, 0);
    if (pthread_create(&thread, NULL, worker, NULL))
      fail("pthread_create");
    while (!atomic_load(&tid))
      usleep(100);
    unsigned int first = activate(2);
    /* Let delayed completion claim the first grant before replacing it. */
    usleep(10000);
    unsigned int second = activate(3);
    if (__atomic_load_n(&slots[2].complete_gen, __ATOMIC_ACQUIRE) != first ||
        slots[2].status != KFLUX_STATUS_CANCELLED)
      fail("first grant not cancelled");
    usleep(10000);
    unsigned int final = activate(2);
    if (__atomic_load_n(&slots[3].complete_gen, __ATOMIC_ACQUIRE) != second ||
        slots[3].status != KFLUX_STATUS_CANCELLED)
      fail("second grant not cancelled");
    atomic_store(&enter, 1);
    if (pthread_join(thread, NULL))
      fail("pthread_join");
    while (__atomic_load_n(&slots[2].complete_gen, __ATOMIC_ACQUIRE) != final)
      usleep(100);
    if (slots[2].status != KFLUX_STATUS_OK)
      fail("final grant status");
  }
  puts("PASS: 100 cross-core pending-grant replacements");
  munmap(slots, KFLUX_MAX_CORES * sizeof(*slots));
  close(fd);
  return 0;
}
