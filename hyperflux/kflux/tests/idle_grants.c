// SPDX-License-Identifier: GPL-2.0-only
/*
 * Run only in an isolated VM with CPUs 0, 1 and 2 online and kflux loaded.
 * Build: cc -O2 -pthread -I.. idle_grants.c -o idle_grants
 * Run: ./idle_grants 1; ./idle_grants 2
 * Add a second argument to notify through INTR when no idle driver is present.
 * With a debug kernel, also require clean dmesg and debug_locks=1 afterwards.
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

static int fd, worker_cpu = 1, notify;
static atomic_int tid, enter, completed;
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

static void publish(unsigned int generation, unsigned int action)
{
  unsigned long mask = 1UL << 2;
  struct kflux_intr_req req = { .len = sizeof(mask), .mask = &mask };

  slots[2].vcpu_tid = atomic_load(&tid);
  slots[2].action = action;
  __atomic_store_n(&slots[2].gen, generation, __ATOMIC_RELEASE);
  if (notify && ioctl(fd, KFLUX_IOC_INTR, &req))
    fail("notify");
}

static void *worker(void *unused)
{
  (void)unused;
  pin(worker_cpu);
  atomic_store(&tid, syscall(SYS_gettid));
  while (!atomic_load(&enter))
    usleep(1000);
  for (int i = 1; i <= 20; i++) {
    int cpu = ioctl(fd, i == 1 ? KFLUX_IOC_START : KFLUX_IOC_PARK);
    if (cpu != 2 || sched_getcpu() != 2)
      fail("grant placement");
    atomic_store(&completed, i);
  }
  return NULL;
}

int main(int argc, char **argv)
{
  pthread_t thread;
  if (argc > 1)
    worker_cpu = atoi(argv[1]);
  if (worker_cpu != 1 && worker_cpu != 2)
    fail("worker CPU must be 1 or 2");
  notify = argc > 2;
  setbuf(stdout, NULL);
  alarm(20);
  pin(0);
  fd = open("/dev/kflux", O_RDWR);
  if (fd < 0 || ioctl(fd, KFLUX_IOC_GET_API_VER) != KFLUX_API_VERSION)
    fail("open or ABI");
  slots = mmap(NULL, KFLUX_MAX_CORES * sizeof(*slots), PROT_READ | PROT_WRITE,
               MAP_SHARED, fd, 0);
  if (slots == MAP_FAILED)
    fail("mmap");
  if (pthread_create(&thread, NULL, worker, NULL))
    fail("pthread_create");
  while (!atomic_load(&tid))
    usleep(1000);

  /* Retire an accepted grant before START, then reuse its core and task. */
  publish(1, KFLUX_ACT_ACTIVATE);
  while (__atomic_load_n(&slots[2].last_gen, __ATOMIC_ACQUIRE) != 1)
    usleep(1000);
  publish(2, KFLUX_ACT_CANCEL);
  while (__atomic_load_n(&slots[2].complete_gen, __ATOMIC_ACQUIRE) != 2)
    usleep(1000);
  if (slots[2].status != KFLUX_STATUS_CANCELLED)
    fail("cancel status");

  for (unsigned int g = 3; g <= 22; g++) {
    if (g > 3)
      while (ioctl(fd, KFLUX_IOC_IS_PARKED, atomic_load(&tid)) != 1)
        usleep(1000);
    publish(g, KFLUX_ACT_ACTIVATE);
    if (g == 3) {
      while (__atomic_load_n(&slots[2].last_gen, __ATOMIC_ACQUIRE) != g)
        usleep(1000);
      if (slots[2].status != KFLUX_STATUS_PENDING_WAITER)
        fail("pending waiter");
      atomic_store(&enter, 1);
    }
    while (__atomic_load_n(&slots[2].complete_gen, __ATOMIC_ACQUIRE) != g)
      usleep(1000);
    while (atomic_load(&completed) < (int)g - 2)
      usleep(1000);
    if (slots[2].status != KFLUX_STATUS_OK)
      fail("completion status");
  }
  if (pthread_join(thread, NULL))
    fail("pthread_join");
  printf("PROBE PASS: cancellation and 20 grants, source CPU=%d, INTR=%d\n",
         worker_cpu, notify);
  munmap(slots, KFLUX_MAX_CORES * sizeof(*slots));
  close(fd);
  return 0;
}
