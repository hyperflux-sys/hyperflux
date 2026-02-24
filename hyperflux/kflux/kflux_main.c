/*
 * kflux_main.c - kFlux kernel module for microsecond-scale VM core scheduling
 *
 * Inspired by Caladan's ksched kernel module, adapted for the VM context.
 * Provides accelerated core pinning/unpinning using direct kernel APIs
 * (set_cpus_allowed_ptr, wake_up_process) instead of userspace syscalls.
 *
 * Communication with userspace uses a shared-memory region with generation
 * counters for lockless signaling, identical to Caladan's design.
 *
 * Key differences from Caladan's ksched:
 * - Operates on vCPU threads (which call KVM_RUN) instead of bare-metal tasks
 * - Uses action-based commands (ACTIVATE/DEACTIVATE) rather than just tid+gen
 * - Hijacks cpuidle to run an idle handler on each core for sub-µs wake latency
 *
 * Design invariant (following Caladan):
 * - Per-CPU state is ONLY accessed via this_cpu_ptr() from the local CPU.
 * - Cross-CPU communication happens exclusively through shared memory
 * (kflux_shm).
 * - No cross-CPU per_cpu_ptr() writes (violated in prior version, now fixed).
 */

#include <asm/io.h>
#include <asm/mwait.h>
#include <linux/capability.h>
#include <linux/cdev.h>
#include <linux/cpuidle.h>
#include <linux/cpumask.h>
#include <linux/delay.h>
#include <linux/device.h>
#include <linux/fs.h>
#include <linux/init.h>
#include <linux/kernel.h>
#include <linux/mm.h>
#include <linux/module.h>
#include <linux/pid.h>
#include <linux/sched.h>
#include <linux/sched/signal.h>
#include <linux/sched/task.h>
#include <linux/signal.h>
#include <linux/slab.h>
#include <linux/smp.h>
#include <linux/uaccess.h>
#include <linux/vmalloc.h>

#include "kflux.h"

MODULE_LICENSE("GPL");
MODULE_AUTHOR("HyperFlux");
MODULE_DESCRIPTION("kFlux: Microsecond-scale VM core scheduler");
MODULE_VERSION("0.1");

/*
 * Per-CPU state tracking.
 *
 * Following Caladan's ksched_percpu pattern:
 * - Only accessed via this_cpu_ptr() from the local CPU
 * - running_task holds a get_task_struct() reference (like Caladan)
 * - No cross-CPU writes to this structure
 */
struct kflux_percpu {
  unsigned int last_gen;            /* Last generation we processed */
  struct task_struct *running_task; /* Task currently assigned (refcounted) */
};

DEFINE_PER_CPU(struct kflux_percpu, kp);
static struct kflux_shm_core *kflux_shm; /* Shared memory pages */
static struct cdev kflux_cdev;
static struct class *kflux_class;
static dev_t kflux_devno;
static bool kflux_initialized;
static bool has_mwait;

/* Forward declaration — used by kflux_poll_shm before definition */
static void kflux_ipi_handler(void *unused);

/* cpuidle hijack state — backup so we can restore on module unload */
static struct cpuidle_state backup_idle_state;
static int backup_state_count;

/*
 * kflux_lookup_task - Find a task by its TID
 *
 * Like Caladan's ksched, we look up the task struct from a TID.
 * The caller must hold rcu_read_lock().
 */
static struct task_struct *kflux_lookup_task(pid_t tid) {
  struct pid *pid;

  pid = find_vpid(tid);
  if (!pid)
    return NULL;
  return pid_task(pid, PIDTYPE_PID);
}

/*
 * kflux_cleanup_core - Release the current running task on this core
 *
 * Following Caladan's ksched_cleanup_core pattern: drops the
 * get_task_struct() reference we acquired during activation.
 */
static void kflux_cleanup_core(struct kflux_percpu *p) {
  if (p->running_task) {
    put_task_struct(p->running_task);
    p->running_task = NULL;
  }
}

/*
 * kflux_do_activate - Pin a task to this core and wake it
 *
 * This is the core actuation function, replacing the userspace
 * sched_setaffinity syscall with direct kernel API calls:
 * - cpumask_of(core) for zero-alloc pinning (Caladan pattern, no GFP_KERNEL)
 * - wake_up_process() if the task is sleeping
 * - get_task_struct() for proper reference counting (Caladan pattern)
 *
 * Latency: <1μs vs ~5μs for sched_setaffinity syscall
 *
 * NOTE: Unlike the prior version, this does NOT write to remote per-CPU
 * state. The cpuidle handler calls this on the local core only.
 * The ioctl path also calls this but per-CPU state is only updated
 * from the local cpuidle handler.
 */
static int kflux_do_activate(struct kflux_shm_core *shm, struct kflux_percpu *p,
                             unsigned int core) {
  struct task_struct *t;
  pid_t tid = shm->vcpu_tid;
  int ret;

  if (unlikely(core >= nr_cpu_ids || !cpu_online(core))) {
    shm->status = KFLUX_STATUS_ERR_CORE;
    return -EINVAL;
  }

  /* Release previous task on this core (like Caladan's ksched_next_tid) */
  kflux_cleanup_core(p);

  if (unlikely(tid == 0))
    return 0;

  rcu_read_lock();
  t = kflux_lookup_task(tid);
  if (unlikely(!t)) {
    rcu_read_unlock();
    shm->status = KFLUX_STATUS_ERR_TID;
    return -ESRCH;
  }

  /*
   * Pin to the target core using cpumask_of() — a pre-allocated
   * static per-CPU mask. No dynamic allocation, safe with IRQs disabled.
   * This is how Caladan does it (ksched_main.c:147).
   */
  ret = set_cpus_allowed_ptr(t, cpumask_of(core));
  if (unlikely(ret)) {
    rcu_read_unlock();
    shm->status = KFLUX_STATUS_ERR_PERM;
    return ret;
  }

  /* Take a reference (like Caladan's ksched_next_tid:154) */
  get_task_struct(t);
  p->running_task = t;

  /* Wake the task if it's sleeping (e.g., parked on KFLUX_IOC_PARK) */
  wake_up_process(t);
  rcu_read_unlock();

  shm->status = KFLUX_STATUS_OK;
  return 0;
}

/*
 * kflux_do_deactivate - Unpin a task from its core
 *
 * Resets the task's CPU affinity to all online CPUs, effectively
 * releasing the core. Sends SIGUSR1 to trigger VMExit.
 *
 * NOTE: Unlike the prior version, this does NOT iterate over all CPUs'
 * per-CPU data. It only sends the signal and resets affinity.
 * Local per-CPU cleanup happens in kflux_cleanup_core() when the
 * cpuidle handler processes the next command.
 */
static int kflux_do_deactivate(struct kflux_shm_core *shm,
                               struct kflux_percpu *p) {
  struct task_struct *t;
  pid_t tid = shm->vcpu_tid;

  rcu_read_lock();
  t = kflux_lookup_task(tid);
  if (!t) {
    rcu_read_unlock();
    shm->status = KFLUX_STATUS_ERR_TID;
    return -ESRCH;
  }

  /* Reset affinity to all online CPUs */
  set_cpus_allowed_ptr(t, cpu_online_mask);

  /*
   * Send SIGUSR1 to the vCPU thread to trigger a VMExit.
   * When the vCPU thread is in KVM_RUN, a signal causes it
   * to exit with EINTR, giving the VMM a chance to check
   * for park/deactivation commands.
   */
  send_sig(SIGUSR1, t, 0);
  rcu_read_unlock();

  /* Clean up the local task reference if it matches */
  if (p && p->running_task && task_pid_nr(p->running_task) == tid) {
    kflux_cleanup_core(p);
  }

  shm->status = KFLUX_STATUS_OK;
  return 0;
}

/*
 * kflux_dispatch_cmd - Dispatch a single command from a shm slot
 *
 * Always called on the LOCAL core with a valid per-CPU pointer.
 * Reads the action field and calls the appropriate handler.
 */
static void kflux_dispatch_cmd(struct kflux_shm_core *shm,
                               struct kflux_percpu *p, unsigned int core) {
  switch (READ_ONCE(shm->action)) {
  case KFLUX_ACT_ACTIVATE:
    kflux_do_activate(shm, p, core);
    break;
  case KFLUX_ACT_DEACTIVATE:
    kflux_do_deactivate(shm, p);
    break;
  case KFLUX_ACT_IDLE:
  default:
    shm->status = KFLUX_STATUS_OK;
    break;
  }
}

/*
 * kflux_poll_shm - Process pending commands in shared memory
 *
 * Scans all core slots for generation counter changes.
 * This is the ioctl-driven fallback path — used for cores that are
 * not idle. The cpuidle handler handles idle cores directly.
 *
 * LOCAL core: claim gen via cmpxchg + dispatch with this_cpu_ptr.
 * REMOTE cores: do NOT cmpxchg or dispatch — just note the change
 * and send a batched IPI. The remote core's cpuidle handler or
 * kflux_park handler will self-dispatch when it wakes.
 */
static void kflux_poll_shm(void) {
  unsigned int i;
  unsigned int max_cores = min_t(unsigned int, nr_cpu_ids, KFLUX_MAX_CORES);
  int local_cpu;
  cpumask_var_t ipi_mask;

  if (!kflux_shm)
    return;

  if (!alloc_cpumask_var(&ipi_mask, GFP_KERNEL))
    return;
  cpumask_clear(ipi_mask);

  local_cpu =
      get_cpu(); /* disables preemption — smp_processor_id() is unsafe here */

  for (i = 0; i < max_cores; i++) {
    struct kflux_shm_core *shm = &kflux_shm[i];
    unsigned int gen, old_gen;

    gen = smp_load_acquire(&shm->gen);
    old_gen = READ_ONCE(shm->last_gen);
    if (gen == old_gen)
      continue;

    if ((int)i == local_cpu) {
      /*
       * Local core: claim gen via cmpxchg + dispatch locally.
       * The cmpxchg prevents double dispatch if the cpuidle handler
       * on this core is also processing the same gen change.
       */
      if (cmpxchg(&shm->last_gen, old_gen, gen) != old_gen)
        continue;

      WRITE_ONCE(shm->busy, 1);

      {
        struct kflux_percpu *p = this_cpu_ptr(&kp);
        kflux_dispatch_cmd(shm, p, i);
        p->last_gen = gen;
      }

      WRITE_ONCE(shm->busy, 0);
    } else {
      /*
       * Remote core: do NOT claim last_gen — let the remote core
       * claim it when it self-dispatches via kflux_idle or kflux_park.
       * Just mark this core for an IPI nudge to exit MWAIT.
       */
      if (cpu_online(i))
        cpumask_set_cpu(i, ipi_mask);
    }
  }

  put_cpu();

  /* Send batched IPI to all remote cores with pending commands */
  if (!cpumask_empty(ipi_mask))
    smp_call_function_many(ipi_mask, kflux_ipi_handler, NULL, 0);

  free_cpumask_var(ipi_mask);
}

/*
 * kflux_mwait_on_addr - Power-efficient wait for a memory address to change
 *
 * Uses MONITOR/MWAIT instructions to sleep the core until the watched
 * address changes value, identical to Caladan's ksched_mwait_on_addr.
 * Falls back to udelay polling if MWAIT is unavailable.
 */
static unsigned int kflux_mwait_on_addr(const unsigned int *addr,
                                        unsigned int hint, unsigned int val) {
  unsigned int cur;
  size_t i;

  lockdep_assert_irqs_disabled();

  if (!has_mwait) {
    for (i = 0; i < 10; i++) {
      cur = READ_ONCE(*addr);
      if (cur != val)
        return cur;
      udelay(1);
    }
    return cur;
  }

  /* first see if the condition is met without waiting */
  cur = smp_load_acquire(addr);
  if (cur != val)
    return cur;

  /* then arm the monitor address and recheck to avoid a race */
  __monitor(addr, 0, 0);
  cur = smp_load_acquire(addr);
  if (cur != val)
    return cur;

  /* finally, execute mwait, and recheck after waking up */
  __mwait(hint, MWAIT_ECX_INTERRUPT_BREAK);
  return smp_load_acquire(addr);
}

/*
 * kflux_idle - cpuidle handler for managed cores
 *
 * Replaces the system's default idle handler (via cpuidle hijack).
 * Runs ON each idle core, using this_cpu_ptr() for per-CPU state access.
 *
 * When a core goes idle, this handler:
 * 1. Marks the core as not-busy in shared memory
 * 2. Uses MWAIT to efficiently wait for the gen counter to change
 * 3. When the gen changes, dispatches the command locally on this core
 *
 * This gives sub-µs command latency vs the ioctl path which requires
 * a cross-core roundtrip. Directly follows Caladan's ksched_idle pattern.
 */
static int __cpuidle kflux_idle(struct cpuidle_device *dev,
                                struct cpuidle_driver *drv, int index) {
  struct kflux_percpu *p;
  struct kflux_shm_core *s;
  unsigned int gen, hint;
  int cpu;

  lockdep_assert_irqs_disabled();

  cpu = get_cpu();
  p = this_cpu_ptr(&kp);

  /* Guard: if cpu >= KFLUX_MAX_CORES, just do a normal idle */
  if (unlikely(cpu >= KFLUX_MAX_CORES)) {
    put_cpu();
    return index;
  }

  s = &kflux_shm[cpu];

  /*
   * Check if we entered idle with a task still running
   * (like Caladan's ksched_idle lines 215-223).
   * If the task is exiting, clean it up.
   */
  if (unlikely(p->running_task)) {
    if (p->running_task->flags & PF_EXITING) {
      kflux_cleanup_core(p);
    } else {
      /* Task is still alive — brief wait then exit idle */
      kflux_mwait_on_addr(&s->gen, 0, s->gen);
      put_cpu();
      return index;
    }
  }

  /* Mark the core as idle if a new request isn't already waiting */
  if (smp_load_acquire(&s->gen) == p->last_gen)
    WRITE_ONCE(s->busy, 0);

  /* Use MWAIT to efficiently wait for the next scheduling command */
  hint = READ_ONCE(s->mwait_hint);
  gen = kflux_mwait_on_addr(&s->gen, hint, p->last_gen);

  if (gen != p->last_gen) {
    /*
     * Atomically claim this command — prevents race with ioctl poll path.
     * If the ioctl path already CAS'd last_gen, we skip dispatch but still
     * update p->last_gen to avoid re-processing on the next idle entry.
     */
    if (cmpxchg(&s->last_gen, p->last_gen, gen) != p->last_gen) {
      p->last_gen = gen;
    } else {
      WRITE_ONCE(s->busy, 1);
      p->last_gen = gen;

      kflux_dispatch_cmd(s, p, cpu);

      /* Set busy based on whether we have a running task (Caladan pattern) */
      WRITE_ONCE(s->busy, p->running_task != NULL);

      /*
       * wake_up_process() inside kflux_do_activate may have re-enabled
       * interrupts. Re-disable them as cpuidle expects irqs off on return.
       * Same workaround as Caladan's ksched_idle.
       */
      if (!irqs_disabled())
        raw_local_irq_disable();
    }
  }

  put_cpu();
  return index;
}

/*
 * kflux_cpuidle_hijack - Replace the system idle handler with kflux_idle
 *
 * Follows Caladan's approach: replaces cpuidle_driver.states[0].enter
 * with our handler and forces state_count=1 so only our state is used.
 * Backs up the original state for restoration on module unload.
 */
static int __init kflux_cpuidle_hijack(void) {
  struct cpuidle_driver *drv;

  drv = cpuidle_get_driver();
  if (!drv) {
    pr_warn("kflux: no cpuidle driver found, skipping hijack\n");
    return -ENOENT;
  }
  if (drv->state_count <= 0) {
    pr_warn("kflux: cpuidle driver has no states, skipping hijack\n");
    return -EINVAL;
  }

  cpuidle_pause_and_lock();
  backup_idle_state = drv->states[0];
  backup_state_count = drv->state_count;
  drv->states[0].enter = kflux_idle;
  drv->states[0].flags = CPUIDLE_FLAG_NONE;
  drv->state_count = 1;
  try_module_get(drv->owner);
  cpuidle_resume_and_unlock();

  pr_info("kflux: cpuidle hijack installed (driver: %s)\n", drv->name);
  return 0;
}

static void __exit kflux_cpuidle_unhijack(void) {
  struct cpuidle_driver *drv;

  drv = cpuidle_get_driver();
  if (!drv)
    return;

  cpuidle_pause_and_lock();
  drv->states[0] = backup_idle_state;
  drv->state_count = backup_state_count;
  module_put(drv->owner);
  cpuidle_resume_and_unlock();

  pr_info("kflux: cpuidle unhijacked\n");
}

/*
 * kflux_send_ipi_batch - Send IPIs to a batch of cores
 *
 * Like Caladan's KSCHED_IOC_INTR, sends IPIs to cores specified
 * by a bitmask. Useful for triggering VMExits on multiple vCPUs
 * simultaneously (e.g., for broadcast preemption).
 */
/*
 * kflux_ipi_handler - IPI handler invoked on target cores
 *
 * Intentionally empty: the IPI itself is the signal. When a vCPU thread
 * is in KVM_RUN, the interrupt causes a VMExit. Following Caladan's
 * ksched_ipi pattern.
 */
static void kflux_ipi_handler(void *unused) {
  /* IPI delivery is sufficient — no action needed on the target core */
}

static int kflux_send_ipi_batch(struct kflux_intr_req __user *ureq) {
  struct kflux_intr_req req;
  struct cpumask *mask;
  int ret = 0;

  if (copy_from_user(&req, ureq, sizeof(req)))
    return -EFAULT;

  if (req.len > cpumask_size())
    return -EINVAL;

  mask = kzalloc(cpumask_size(), GFP_KERNEL);
  if (!mask)
    return -ENOMEM;

  if (copy_from_user(mask, req.mask, req.len)) {
    ret = -EFAULT;
    goto out;
  }

  /* Only target online CPUs */
  cpumask_and(mask, mask, cpu_online_mask);

  /* Send IPI to each target core (non-blocking, like Caladan's ksched_ipi) */
  smp_call_function_many(mask, kflux_ipi_handler, NULL, 0);

out:
  kfree(mask);
  return ret;
}

/*
 * kflux_mmap - Map shared memory region to userspace
 *
 * This allows Fluxion (userspace VMM) to directly write commands
 * and read results without any syscall overhead, just like Caladan.
 *
 * Uses remap_vmalloc_range() with cached memory, matching Caladan's
 * ksched_mmap() pattern. Prior version used pgprot_noncached() which
 * caused 10-100x slower access — unnecessary since the generation
 * counter protocol already provides correct memory ordering via
 * smp_load_acquire/smp_store_release.
 */
static int kflux_mmap(struct file *file, struct vm_area_struct *vma) {
  /* Only privileged users can access the shared region (matches Caladan) */
  if (!capable(CAP_SYS_ADMIN))
    return -EACCES;

  if (!kflux_shm)
    return -ENOMEM;

  /* Use cached mapping via remap_vmalloc_range (Caladan pattern) */
  return remap_vmalloc_range(vma, (void *)kflux_shm, vma->vm_pgoff);
}

/*
 * kflux_park - Self-dispatch next task before sleeping
 *
 * Port of Caladan's ksched_park (ksched_main.c:282-340). When a vCPU
 * thread calls KFLUX_IOC_PARK, it first checks its own core's shm slot
 * for a pending command and dispatches it locally — ensuring p->running_task
 * is always updated by the local CPU.
 *
 * Returns CPU id (>= 0) on successful wakeup, negative errno on error.
 */
static long kflux_park(void) {
  struct kflux_percpu *p;
  struct kflux_shm_core *s;
  unsigned int gen;
  int cpu;

  cpu = get_cpu();
  p = this_cpu_ptr(&kp);

  if (unlikely(cpu >= KFLUX_MAX_CORES)) {
    put_cpu();
    return -EINVAL;
  }

  s = &kflux_shm[cpu];

  if (unlikely(signal_pending(current))) {
    put_cpu();
    return -EINTR;
  }

  /* If we weren't the tracked task, skip dispatch and go to sleep */
  if (unlikely(current != p->running_task))
    goto park;

  /* Check if a new command is pending for this core */
  gen = smp_load_acquire(&s->gen);
  if (gen == p->last_gen) {
    /* No new command — release our task ref and go idle */
    WRITE_ONCE(s->busy, 0);
    kflux_cleanup_core(p);
    goto park;
  }

  /*
   * New command pending. Check if it's re-activating the same thread
   * (fast path — no context switch needed).
   */
  if (READ_ONCE(s->action) == KFLUX_ACT_ACTIVATE &&
      READ_ONCE(s->vcpu_tid) == task_pid_nr(current)) {
    WRITE_ONCE(s->busy, 1);
    s->status = KFLUX_STATUS_OK;
    p->last_gen = gen;
    smp_store_release(&s->last_gen, gen);
    put_cpu();
    return cpu;
  }

  /* Different command or different tid — dispatch locally */
  p->last_gen = gen;
  kflux_dispatch_cmd(s, p, cpu);
  WRITE_ONCE(s->busy, p->running_task != NULL);
  smp_store_release(&s->last_gen, gen);

park:
  put_cpu();

  /* Sleep until woken by kflux_do_activate */
  __set_current_state(TASK_INTERRUPTIBLE);
  schedule();
  __set_current_state(TASK_RUNNING);

  /*
   * Post-wakeup recheck (Caladan finish_wake pattern, ksched_main.c:261).
   * If p->running_task != current, we were woken by a spurious signal
   * rather than kflux — the iokernel didn't grant us a core.
   */
  cpu = get_cpu();
  p = this_cpu_ptr(&kp);
  if (unlikely(p->running_task != current)) {
    put_cpu();
    return -EINTR;
  }
  put_cpu();

  return cpu;
}

/*
 * kflux_ioctl - Handle ioctl commands from userspace
 */
static long kflux_ioctl(struct file *file, unsigned int cmd,
                        unsigned long arg) {
  switch (cmd) {
  case KFLUX_IOC_START:
    /*
     * Process any pending commands in shared memory.
     * This is the synchronous polling path — userspace writes
     * commands to shm, then calls this ioctl to trigger processing.
     */
    kflux_poll_shm();
    return 0;

  case KFLUX_IOC_PARK:
    /*
     * Self-dispatch next task and park (Caladan ksched_park pattern).
     * Returns CPU id (>= 0) on successful wakeup, -EINTR on signal.
     */
    return kflux_park();

  case KFLUX_IOC_INTR:
    return kflux_send_ipi_batch((struct kflux_intr_req __user *)arg);

  case KFLUX_IOC_GET_API_VER:
    return KFLUX_API_VERSION;

  case KFLUX_IOC_GETTID:
    return current->pid;

  default:
    return -ENOTTY;
  }
}

static int kflux_open(struct inode *inode, struct file *file) {
  if (!capable(CAP_SYS_ADMIN))
    return -EPERM;
  return 0;
}

static int kflux_release(struct inode *inode, struct file *file) { return 0; }

static const struct file_operations kflux_fops = {
    .owner = THIS_MODULE,
    .open = kflux_open,
    .release = kflux_release,
    .mmap = kflux_mmap,
    .unlocked_ioctl = kflux_ioctl,
    .compat_ioctl = kflux_ioctl,
};

/*
 * kflux_init_shm - Allocate shared memory region
 *
 * Uses vmalloc_user() like Caladan (ksched_main.c:560), which provides:
 * - Page-aligned allocation suitable for mmap to userspace
 * - Normal cached memory (no need for pgprot_noncached)
 * - Compatible with remap_vmalloc_range()
 */
static int kflux_init_shm(void) {
  unsigned long total_size;

  total_size = sizeof(struct kflux_shm_core) * KFLUX_MAX_CORES;

  kflux_shm = (struct kflux_shm_core *)vmalloc_user(total_size);
  if (!kflux_shm) {
    pr_err("kflux: failed to allocate shared memory (%lu bytes)\n", total_size);
    return -ENOMEM;
  }

  memset(kflux_shm, 0, total_size);

  pr_info("kflux: allocated %lu bytes for shared memory (vmalloc_user)\n",
          total_size);
  return 0;
}

static int __init kflux_init(void) {
  int ret;

  has_mwait = cpu_has(&boot_cpu_data, X86_FEATURE_MWAIT);
  if (!has_mwait)
    pr_warn("kflux: MWAIT not available, using udelay fallback\n");

  /* Register character device */
  kflux_devno = MKDEV(KFLUX_MAJOR, KFLUX_MINOR);
  ret = register_chrdev_region(kflux_devno, 1, "kflux");
  if (ret < 0) {
    pr_err("kflux: failed to register chrdev region (major=%d)\n", KFLUX_MAJOR);
    return ret;
  }

  cdev_init(&kflux_cdev, &kflux_fops);
  kflux_cdev.owner = THIS_MODULE;
  ret = cdev_add(&kflux_cdev, kflux_devno, 1);
  if (ret < 0) {
    pr_err("kflux: failed to add cdev\n");
    goto err_cdev;
  }

  /* Create device class and device node */
  kflux_class = class_create("kflux");
  if (IS_ERR(kflux_class)) {
    ret = PTR_ERR(kflux_class);
    pr_err("kflux: failed to create device class\n");
    goto err_class;
  }

  if (IS_ERR(device_create(kflux_class, NULL, kflux_devno, NULL, "kflux"))) {
    ret = -ENOMEM;
    pr_err("kflux: failed to create device\n");
    goto err_device;
  }

  /* Allocate shared memory */
  ret = kflux_init_shm();
  if (ret < 0)
    goto err_shm;

  /* Per-CPU state is zero-initialized by DEFINE_PER_CPU */

  /* Hijack cpuidle — best-effort, ioctl fallback still works without it */
  ret = kflux_cpuidle_hijack();
  if (ret) {
    pr_warn("kflux: cpuidle hijack failed (%d), ioctl-only mode\n", ret);
    /* Non-fatal: continue without cpuidle hijack */
  }

  kflux_initialized = true;
  pr_info(
      "kflux: initialized (version %d, max_cores=%d, online=%d, mwait=%s)\n",
      KFLUX_API_VERSION, KFLUX_MAX_CORES, num_online_cpus(),
      has_mwait ? "yes" : "no");
  return 0;

err_shm:
  device_destroy(kflux_class, kflux_devno);
err_device:
  class_destroy(kflux_class);
err_class:
  cdev_del(&kflux_cdev);
err_cdev:
  unregister_chrdev_region(kflux_devno, 1);
  return ret;
}

static void __exit kflux_exit(void) {
  int cpu;
  struct kflux_percpu *p;

  kflux_initialized = false;

  /* Restore the original cpuidle handler before freeing shm */
  kflux_cpuidle_unhijack();

  /* Clean up per-CPU task references (like Caladan's ksched_exit) */
  for_each_online_cpu(cpu) {
    p = per_cpu_ptr(&kp, cpu);
    if (p->running_task)
      put_task_struct(p->running_task);
  }

  if (kflux_shm) {
    vfree(kflux_shm);
    kflux_shm = NULL;
  }

  device_destroy(kflux_class, kflux_devno);
  class_destroy(kflux_class);
  cdev_del(&kflux_cdev);
  unregister_chrdev_region(kflux_devno, 1);

  pr_info("kflux: unloaded\n");
}

module_init(kflux_init);
module_exit(kflux_exit);
