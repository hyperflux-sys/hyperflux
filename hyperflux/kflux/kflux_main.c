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
#include <linux/signal.h>
#include <linux/slab.h>
#include <linux/smp.h>
#include <linux/uaccess.h>

#include "kflux.h"

MODULE_LICENSE("GPL");
MODULE_AUTHOR("HyperFlux");
MODULE_DESCRIPTION("kFlux: Microsecond-scale VM core scheduler");
MODULE_VERSION("0.1");

/* Per-CPU state tracking */
struct kflux_percpu {
  unsigned int last_gen; /* Last generation we processed */
  pid_t current_tid;     /* TID currently assigned to this core */
  bool managed;          /* Whether this core is managed by kFlux */
};

/* Per-CPU state tracking, matching Caladan's DEFINE_PER_CPU(struct
 * ksched_percpu, kp). Each core's data lives on its own cache line — no false
 * sharing, no lock needed. The cpuidle handler uses this_cpu_ptr() for
 * zero-copy local access. */
DEFINE_PER_CPU(struct kflux_percpu, kp);
static struct kflux_shm_core *kflux_shm; /* Shared memory pages */
static unsigned long kflux_shm_order;    /* Page order for shm allocation */
static struct cdev kflux_cdev;
static struct class *kflux_class;
static dev_t kflux_devno;
static bool kflux_initialized;
static bool has_mwait;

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
 * kflux_do_activate - Pin a task to a specific core and wake it
 *
 * This is the core actuation function, replacing the userspace
 * sched_setaffinity syscall with direct kernel API calls:
 * - set_cpus_allowed_ptr() for pinning (no syscall overhead)
 * - wake_up_process() if the task is sleeping
 *
 * Latency: <1μs vs ~5μs for sched_setaffinity syscall
 */
static int kflux_do_activate(struct kflux_shm_core *shm) {
  struct task_struct *t;
  cpumask_var_t mask;
  pid_t tid = shm->vcpu_tid;
  unsigned int core = shm->target_core;
  int ret;

  if (core >= nr_cpu_ids || !cpu_online(core)) {
    shm->status = KFLUX_STATUS_ERR_CORE;
    return -EINVAL;
  }

  if (!alloc_cpumask_var(&mask, GFP_KERNEL)) {
    shm->status = KFLUX_STATUS_ERR_PERM;
    return -ENOMEM;
  }

  rcu_read_lock();
  t = kflux_lookup_task(tid);
  if (!t) {
    rcu_read_unlock();
    free_cpumask_var(mask);
    shm->status = KFLUX_STATUS_ERR_TID;
    return -ESRCH;
  }

  /* Pin to the target core using direct kernel API */
  cpumask_clear(mask);
  cpumask_set_cpu(core, mask);
  ret = set_cpus_allowed_ptr(t, mask);
  if (ret) {
    rcu_read_unlock();
    free_cpumask_var(mask);
    shm->status = KFLUX_STATUS_ERR_PERM;
    return ret;
  }

  /* Wake the task if it's sleeping (e.g., parked on KFLUX_IOC_PARK) */
  wake_up_process(t);
  rcu_read_unlock();
  free_cpumask_var(mask);

  /* Update tracking */
  if (core < nr_cpu_ids) {
    struct kflux_percpu *p = per_cpu_ptr(&kp, core);
    p->current_tid = tid;
    p->managed = true;
  }

  shm->status = KFLUX_STATUS_OK;
  return 0;
}

/*
 * kflux_do_deactivate - Unpin a task from its core
 *
 * Resets the task's CPU affinity to all online CPUs, effectively
 * releasing the core. Optionally sends a signal to trigger VMExit.
 */
static int kflux_do_deactivate(struct kflux_shm_core *shm) {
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

  /* Clear tracking for any core that had this TID */
  {
    unsigned int i;
    for (i = 0; i < nr_cpu_ids; i++) {
      struct kflux_percpu *p = per_cpu_ptr(&kp, i);
      if (p->current_tid == tid) {
        p->current_tid = 0;
        p->managed = false;
      }
    }
  }

  shm->status = KFLUX_STATUS_OK;
  return 0;
}

/*
 * kflux_dispatch_cmd - Dispatch a single command from a shm slot
 *
 * Shared between the ioctl polling path and the cpuidle handler.
 * Reads the action field and calls the appropriate handler.
 */
static void kflux_dispatch_cmd(struct kflux_shm_core *shm) {
  switch (READ_ONCE(shm->action)) {
  case KFLUX_ACT_ACTIVATE:
    kflux_do_activate(shm);
    break;
  case KFLUX_ACT_DEACTIVATE:
    kflux_do_deactivate(shm);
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
 */
static void kflux_poll_shm(void) {
  unsigned int i;
  unsigned int max_cores = min_t(unsigned int, nr_cpu_ids, KFLUX_MAX_CORES);

  if (!kflux_shm)
    return;

  for (i = 0; i < max_cores; i++) {
    struct kflux_shm_core *shm = &kflux_shm[i];
    struct kflux_percpu *p = per_cpu_ptr(&kp, i);
    unsigned int gen;

    /* Read generation with acquire semantics */
    gen = smp_load_acquire(&shm->gen);
    if (gen == p->last_gen)
      continue;

    /* Mark as busy while processing */
    WRITE_ONCE(shm->busy, 1);

    kflux_dispatch_cmd(shm);

    /* Update last_gen and clear busy with release semantics */
    p->last_gen = gen;
    smp_store_release(&shm->last_gen, gen);
    WRITE_ONCE(shm->busy, 0);
  }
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

  /* Mark the core as idle if a new request isn't already waiting */
  if (smp_load_acquire(&s->gen) == p->last_gen)
    WRITE_ONCE(s->busy, 0);

  /* Use MWAIT to efficiently wait for the next scheduling command */
  hint = READ_ONCE(s->mwait_hint);
  gen = kflux_mwait_on_addr(&s->gen, hint, p->last_gen);

  if (gen != p->last_gen) {
    WRITE_ONCE(s->busy, 1);
    p->last_gen = gen;

    kflux_dispatch_cmd(s);

    smp_store_release(&s->last_gen, gen);
    WRITE_ONCE(s->busy, 0);

    /*
     * wake_up_process() inside kflux_do_activate may have re-enabled
     * interrupts. Re-disable them as cpuidle expects irqs off on return.
     * Same workaround as Caladan's ksched_idle.
     */
    if (!irqs_disabled())
      raw_local_irq_disable();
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

  pr_info("kflux: cpuidle hijack installed\n");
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
 */
static int kflux_mmap(struct file *file, struct vm_area_struct *vma) {
  unsigned long pfn;
  unsigned long size;

  /* Only privileged users can access the shared region (matches Caladan) */
  if (!capable(CAP_SYS_ADMIN))
    return -EACCES;

  if (!kflux_shm)
    return -ENOMEM;

  size = vma->vm_end - vma->vm_start;
  if (size > (PAGE_SIZE << kflux_shm_order))
    return -EINVAL;

  pfn = virt_to_phys(kflux_shm) >> PAGE_SHIFT;

  /* Map as uncached for consistent shared-memory semantics */
  vma->vm_page_prot = pgprot_noncached(vma->vm_page_prot);

  if (remap_pfn_range(vma, vma->vm_start, pfn, size, vma->vm_page_prot))
    return -EAGAIN;

  return 0;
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
     * Park the calling thread. The thread will sleep until
     * woken by a kflux_do_activate() call from another thread.
     *
     * This replaces the need for futex/condvar sleeping,
     * which has higher overhead.
     */
    set_current_state(TASK_INTERRUPTIBLE);
    schedule();
    return signal_pending(current) ? -EINTR : 0;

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
 * Allocates enough pages to hold KFLUX_MAX_CORES kflux_shm_core entries.
 * Each entry is 64 bytes (cache-line aligned), so for 256 cores we need
 * 256 * 64 = 16384 bytes = 4 pages.
 */
static int kflux_init_shm(void) {
  unsigned long total_size;
  unsigned long order;

  total_size = sizeof(struct kflux_shm_core) * KFLUX_MAX_CORES;
  order = get_order(total_size);

  kflux_shm =
      (struct kflux_shm_core *)__get_free_pages(GFP_KERNEL | __GFP_ZERO, order);
  if (!kflux_shm) {
    pr_err("kflux: failed to allocate shared memory (%lu bytes)\n", total_size);
    return -ENOMEM;
  }

  kflux_shm_order = order;
  pr_info("kflux: allocated %lu bytes (%lu pages) for shared memory\n",
          total_size, 1UL << order);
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
  kflux_initialized = false;

  /* Restore the original cpuidle handler before freeing shm */
  kflux_cpuidle_unhijack();

  if (kflux_shm) {
    free_pages((unsigned long)kflux_shm, kflux_shm_order);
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
