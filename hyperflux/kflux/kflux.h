/* SPDX-License-Identifier: GPL-2.0-only WITH Linux-syscall-note */
/*
 * kflux.h - UAPI for the kFlux kernel module
 *
 * kFlux provides accelerated core scheduling for HyperFlux VMs. It uses
 * shared memory with generation-counter signaling for microsecond-scale core
 * actuation.
 */

#ifndef _UAPI_KFLUX_H
#define _UAPI_KFLUX_H

#include <linux/ioctl.h>
#include <linux/types.h>

/*
 * Character device identity. Major 281 is reserved for this module so the
 * user/kernel ABI stays stable across test and production builds.
 */
#define KFLUX_MAJOR 281
#define KFLUX_MINOR 0

/* API version — bump when the shared memory layout or ioctl contract changes */
#define KFLUX_API_VERSION 7

/* Maximum number of cores kFlux can manage */
#define KFLUX_MAX_CORES 256

/*
 * Actions that userspace writes into kflux_shm_core.action
 */
#define KFLUX_ACT_IDLE 0       /* No action pending */
#define KFLUX_ACT_ACTIVATE 1   /* Pin tid to this core (slot index) and wake */
#define KFLUX_ACT_DEACTIVATE 2 /* Unpin tid and mark core free */
#define KFLUX_ACT_CANCEL 3     /* Cancel any pending grant for tid/core */

/*
 * Status codes written by the kernel into kflux_shm_core.status
 */
#define KFLUX_STATUS_OK 0
#define KFLUX_STATUS_BUSY 1     /* Core is currently processing a command */
#define KFLUX_STATUS_ERR_TID 2  /* TID not found */
#define KFLUX_STATUS_ERR_CORE 3 /* Invalid core ID */
#define KFLUX_STATUS_ERR_PERM 4 /* Permission denied */
#define KFLUX_STATUS_PENDING_WAITER 5 /* Waiting for tid to enter kFlux park */
#define KFLUX_STATUS_CANCELLED 6      /* Pending grant cancelled/superseded */

/*
 * Per-core shared memory structure.
 * Userspace writes commands; kernel reads and executes them.
 * Generation counter provides lockless signaling.
 *
 * Layout is VM-specific: userspace publishes one generation-tagged command per
 * managed core and the kernel publishes completion status back in the same
 * cache line.
 */
struct kflux_shm_core {
  /* Written by Fluxion (userspace VMM), read by kFlux (kernel) */
  unsigned int gen;        /* Generation counter (epoch) */
  __s32 vcpu_tid;          /* TID of the vCPU thread */
  unsigned int action;     /* KFLUX_ACT_* */
  unsigned int mwait_hint; /* MWAIT hint for idle power state */

  /* Written by kFlux (kernel), read by Fluxion (userspace) */
  unsigned int last_gen; /* Last processed generation */
  unsigned int busy;     /* Core is busy processing */
  unsigned int status;   /* Result: KFLUX_STATUS_* */
  unsigned int complete_gen; /* Last fully completed generation */
  __s32 pending_tid;         /* TID for an accepted-but-pending grant */
  /*
   * Parked-waiter hash bucket.
   *
   * HyperFlux parks arbitrary vCPU host threads; several can enter
   * KFLUX_IOC_START/PARK on the same Linux CPU before sleeping. Treat these
   * fields as a global TID-keyed waiter table spread across the existing
   * cache-line slots, not as "waiter parked on this CPU".
   */
  __s32 parked_tid;          /* TID currently occupying this waiter bucket */
  unsigned int parked_epoch; /* Incremented on parked_tid transitions */

  /*
   * Core-addressed signal request (written by Fluxion, cleared by kFlux).
   *
   * `sig` holds the command generation the request was stamped with, or 0
   * when no request is armed. kFlux delivers `signum` to the core's current
   * occupant from KFLUX_IOC_INTR's IPI handler, running on that core, and
   * only when `sig` still equals the generation the core has processed.
   * The handler consumes the request either way: an interrupt describes the
   * core's occupant at a point in time, so a request that no longer matches
   * is discarded rather than deferred to an arbitrary later IPI.
   *
   * These occupy what used to be reserved padding, so the slot stays exactly
   * one 64-byte cache line.
   */
  unsigned int sig;    /* Generation the signal request was stamped with */
  unsigned int signum; /* Signal number to deliver (e.g. SIGUSR1) */

  /* Reserved for future extensions (cache-line padding) */
  unsigned long rsv[1];
} __attribute__((aligned(64)));

/*
 * Interrupt request structure for batched IPIs.
 */
struct kflux_intr_req {
  __u64 len;               /* Length of bitmask in bytes */
  const void __user *mask; /* Bitmask of cores to interrupt */
};

/* Signal the exact processed generation-and-TID owner. */
struct kflux_core_signal_req {
  __u32 core_id;
  __u32 processed_generation;
  __u32 signal_number;
  __s32 expected_tid;
};

/*
 * IOCTL commands
 */
#define KFLUX_MAGIC 0xF1
#define KFLUX_IOC_MAXNR 8

/* Attach calling thread as a managed vCPU thread and wait for a core grant */
#define KFLUX_IOC_START _IO(KFLUX_MAGIC, 1)

/* Park calling thread (steady-state wait path after Yield/ParkAck) */
#define KFLUX_IOC_PARK _IO(KFLUX_MAGIC, 2)

/* Send batched interrupts to cores */
#define KFLUX_IOC_INTR _IOW(KFLUX_MAGIC, 3, struct kflux_intr_req)

/* Get API version */
#define KFLUX_IOC_GET_API_VER _IO(KFLUX_MAGIC, 4)

/* Get calling thread's TID (as seen by the kernel) */
#define KFLUX_IOC_GETTID _IO(KFLUX_MAGIC, 5)

/* Abort a specific parked thread without granting it a core (arg = tid) */
#define KFLUX_IOC_ABORT_PARK _IO(KFLUX_MAGIC, 6)

/* Query whether a specific thread currently owns PF_KFLUX_PARKED (arg = tid) */
#define KFLUX_IOC_IS_PARKED _IO(KFLUX_MAGIC, 7)

/* Signal the exact processed generation-and-TID owner. */
#define KFLUX_IOC_SIGNAL_CORE                                                   \
  _IOW(KFLUX_MAGIC, 8, struct kflux_core_signal_req)

#endif /* _UAPI_KFLUX_H */
