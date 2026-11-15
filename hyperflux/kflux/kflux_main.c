/*
 * kflux_main.c - kFlux kernel module for microsecond-scale VM core scheduling
 *
 * Provides accelerated core pinning/unpinning for VM vCPU threads using direct
 * kernel APIs
 * (set_cpus_allowed_ptr, wake_up_process) instead of userspace syscalls.
 *
 * Communication with userspace uses a shared-memory region with generation
 * counters for lockless signaling.
 *
 * Design invariants:
 * - Operates on vCPU threads that call KVM_RUN
 * - Uses action-based commands (ACTIVATE/DEACTIVATE/CANCEL)
 * - Observes shared-memory commands from idle and dispatches them on bound workers
 * - Per-CPU state is accessed only from the local CPU.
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
#include <linux/list.h>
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
#include <linux/version.h>
#include <linux/vmalloc.h>
#include <linux/workqueue.h>
#include <linux/refcount.h>
#include <linux/wait_bit.h>

#include "kflux.h"

MODULE_LICENSE("GPL");
MODULE_AUTHOR("HyperFlux");
MODULE_DESCRIPTION("kFlux: Microsecond-scale VM core scheduler");
MODULE_VERSION("0.1");

#if LINUX_VERSION_CODE < KERNEL_VERSION(6, 1, 0)
#define PF__HOLE__40000000 0x40000000
#endif

/*
 * PF_KFLUX_PARKED — per-task ownership marker for kFlux waiters.
 *
 * Set on task->flags before schedule() in kflux_park().
 * Cleared atomically in kflux_do_activate() under pi_lock.
 * Prevents activating tasks that aren't inside the kFlux waiter contract
 * (e.g., sleeping in a regular syscall, returned to userspace, or already
 * dispatched). A signal-only wake retains this marker until the waiter
 * resleeps, receives an exact grant, or is explicitly aborted.
 */
#define PF_KFLUX_PARKED PF__HOLE__40000000

static void mark_task_parked(struct task_struct *tsk) {
  tsk->flags |= PF_KFLUX_PARKED;
}

static bool try_mark_task_unparked(struct task_struct *tsk) {
  if ((tsk->flags & PF_KFLUX_PARKED) > 0) {
    tsk->flags &= ~PF_KFLUX_PARKED;
    return true;
  }
  return false;
}

/*
 * kflux_task_parked_in_waiter - is @tsk asleep inside the kFlux waiter?
 *
 * Returns true only when the task owns PF_KFLUX_PARKED *and* is not runnable,
 * i.e. it is blocked in KFLUX_IOC_START/KFLUX_IOC_PARK waiting for an exact
 * grant. A task that owns the marker but is momentarily runnable (the signal
 * re-sleep window in kflux_park(), or a wake that has not been consumed yet)
 * is deliberately reported as not parked: callers must stay conservative
 * while ownership of the waiter is still being resolved.
 *
 * The caller must keep @tsk alive (RCU read lock or a task reference).
 */
static bool kflux_task_parked_in_waiter(struct task_struct *tsk) {
  unsigned long flags;
  bool parked;

  raw_spin_lock_irqsave(&tsk->pi_lock, flags);
  parked = (READ_ONCE(tsk->flags) & PF_KFLUX_PARKED) != 0 && !tsk->on_cpu &&
           tsk->__state != TASK_WAKING && !task_is_running(tsk);
  raw_spin_unlock_irqrestore(&tsk->pi_lock, flags);

  return parked;
}

/*
 * Per-CPU state tracking.
 *
 * Per-CPU ownership rules:
 * - Only accessed from the local CPU
 * - running_task holds a get_task_struct() reference
 * - No cross-CPU writes to this structure
 */
struct kflux_percpu {
  unsigned int last_gen;            /* Last generation we processed */
  struct task_struct *running_task; /* Task currently assigned (refcounted) */
  struct kflux_pending_grant
      *pending_grant; /* Local target-core pending completion */
};

DEFINE_PER_CPU(struct kflux_percpu, kp);
static struct kflux_shm_core *kflux_shm; /* Shared memory pages */
static struct cdev kflux_cdev;
static struct class *kflux_class;
static dev_t kflux_devno;
static bool kflux_initialized;
static bool has_mwait;
static bool cpuidle_hijacked;
static struct workqueue_struct *kflux_dispatch_wq;

/* cpuidle hijack state — backup so we can restore on module unload */
static struct cpuidle_state backup_idle_state;
static int backup_state_count;

struct kflux_pending_grant {
  struct list_head retire_node;
  refcount_t refs;
  struct list_head node;
  struct task_struct *task;
  pid_t tid;
  unsigned int target_core;
  unsigned int gen;
  struct kflux_shm_core *shm;
  struct delayed_work dispatch_work;
  bool armed;
  bool cancelled;
};

struct kflux_dispatch_work {
  struct work_struct work;
  unsigned int core;
};

static DEFINE_PER_CPU(struct kflux_dispatch_work, kflux_dispatch);

static LIST_HEAD(kflux_pending_grants);
static DEFINE_SPINLOCK(kflux_pending_lock);

static void kflux_pending_grant_workfn(struct work_struct *work);
static void kflux_remove_pending_grant(struct kflux_pending_grant *grant);

static bool kflux_has_admin_access(void) {
#ifdef KFLUX_TEST_MODE
  return true;
#else
  return capable(CAP_SYS_ADMIN);
#endif
}

/*
 * kflux_lookup_task - Find a task by its TID
 *
 * The caller must resolve a vCPU TID to a task_struct before pinning.
 * The caller must hold rcu_read_lock().
 */
static struct task_struct *kflux_lookup_task(pid_t tid) {
  struct pid *pid;

  pid = find_vpid(tid);
  if (!pid)
    return NULL;
  return pid_task(pid, PIDTYPE_PID);
}

static void kflux_pending_grant_put(struct kflux_pending_grant *grant) {
  if (!grant)
    return;
  if (!refcount_dec_and_test(&grant->refs)) {
    wake_up_var(&grant->refs);
    return;
  }
  put_task_struct(grant->task);
  kfree(grant);
}

static void kflux_queue_pending_retirement_locked(
    struct kflux_pending_grant *grant, struct list_head *release_list) {
  if (!list_empty(&grant->retire_node))
    return;
  refcount_inc(&grant->refs);
  list_add_tail(&grant->retire_node, release_list);
}

static void kflux_release_pending_list(struct list_head *release_list) {
  struct kflux_pending_grant *grant, *tmp;

  list_for_each_entry_safe(grant, tmp, release_list, retire_node) {
    if (cancel_delayed_work_sync(&grant->dispatch_work))
      kflux_pending_grant_put(grant);
    kflux_remove_pending_grant(grant);
    wait_var_event(&grant->refs, refcount_read(&grant->refs) == 1);
    list_del_init(&grant->retire_node);
    kflux_pending_grant_put(grant);
  }
}

static void kflux_cancel_conflicts_locked(struct task_struct *task,
                                          unsigned int target_core,
                                          struct kflux_percpu *p,
                                          struct list_head *release_list) {
  struct kflux_pending_grant *grant, *tmp;

  list_for_each_entry_safe(grant, tmp, &kflux_pending_grants, node) {
    if (grant->task != task && grant->target_core != target_core)
      continue;

    grant->cancelled = true;
    WRITE_ONCE(grant->shm->status, KFLUX_STATUS_CANCELLED);
    WRITE_ONCE(grant->shm->pending_tid, 0);
    smp_store_release(&grant->shm->complete_gen, grant->gen);

    if (p->pending_grant == grant)
      p->pending_grant = NULL;
    kflux_queue_pending_retirement_locked(grant, release_list);
  }
}

static int kflux_queue_pending_activate(struct kflux_shm_core *shm,
                                        struct kflux_percpu *p,
                                        struct task_struct *task,
                                        pid_t tid,
                                        unsigned int core, unsigned int gen) {
  struct kflux_pending_grant *grant;
  LIST_HEAD(release_list);
  unsigned long flags;

  grant = kzalloc(sizeof(*grant), GFP_ATOMIC);
  if (!grant) {
    WRITE_ONCE(shm->status, KFLUX_STATUS_BUSY);
    smp_store_release(&shm->complete_gen, gen);
    return -ENOMEM;
  }

  get_task_struct(task);
  INIT_LIST_HEAD(&grant->node);
  INIT_LIST_HEAD(&grant->retire_node);
  refcount_set(&grant->refs, 1);
  grant->task = task;
  grant->tid = tid;
  grant->target_core = core;
  grant->gen = gen;
  grant->shm = shm;
  INIT_DELAYED_WORK(&grant->dispatch_work, kflux_pending_grant_workfn);

  spin_lock_irqsave(&kflux_pending_lock, flags);
  kflux_cancel_conflicts_locked(task, core, p, &release_list);
  list_add_tail(&grant->node, &kflux_pending_grants);
  spin_unlock_irqrestore(&kflux_pending_lock, flags);

  kflux_release_pending_list(&release_list);

  WRITE_ONCE(shm->pending_tid, tid);
  WRITE_ONCE(shm->status, KFLUX_STATUS_PENDING_WAITER);
  refcount_inc(&grant->refs);
  if (unlikely(!queue_delayed_work_on(core, kflux_dispatch_wq,
                                      &grant->dispatch_work, 0))) {
    kflux_pending_grant_put(grant);
    WRITE_ONCE(grant->cancelled, true);
    WRITE_ONCE(shm->pending_tid, 0);
    WRITE_ONCE(shm->status, KFLUX_STATUS_BUSY);
    smp_store_release(&shm->complete_gen, gen);
    kflux_remove_pending_grant(grant);
    return -EIO;
  }
  return 0;
}

static struct kflux_pending_grant *
kflux_take_pending_for_current(struct task_struct *task) {
  struct kflux_pending_grant *grant;
  unsigned long flags;

  spin_lock_irqsave(&kflux_pending_lock, flags);
  list_for_each_entry(grant, &kflux_pending_grants, node) {
    if (grant->task != task)
      continue;
    if (grant->cancelled || grant->armed)
      continue;
    grant->armed = true;
    /* The waiter may inspect the grant after target-core handoff removes it. */
    refcount_inc(&grant->refs);
    spin_unlock_irqrestore(&kflux_pending_lock, flags);
    return grant;
  }
  spin_unlock_irqrestore(&kflux_pending_lock, flags);
  return NULL;
}

static void kflux_remove_pending_grant(struct kflux_pending_grant *grant) {
  unsigned long flags;
  bool linked = false;

  spin_lock_irqsave(&kflux_pending_lock, flags);
  if (!list_empty(&grant->node)) {
    list_del_init(&grant->node);
    linked = true;
  }
  spin_unlock_irqrestore(&kflux_pending_lock, flags);

  if (linked)
    kflux_pending_grant_put(grant);
}

static int kflux_cancel_pending_for_slot(struct kflux_shm_core *shm,
                                         struct kflux_percpu *p,
                                         unsigned int core, pid_t tid,
                                         unsigned int cancel_gen) {
  struct kflux_pending_grant *grant, *tmp;
  LIST_HEAD(release_list);
  unsigned long flags;
  bool found = false;
  bool already_running = false;

  spin_lock_irqsave(&kflux_pending_lock, flags);
  list_for_each_entry_safe(grant, tmp, &kflux_pending_grants, node) {
    if (grant->target_core != core)
      continue;
    if (tid > 0 && grant->tid != tid)
      continue;

    found = true;
    grant->cancelled = true;
    WRITE_ONCE(grant->shm->status, KFLUX_STATUS_CANCELLED);
    WRITE_ONCE(grant->shm->pending_tid, 0);
    smp_store_release(&grant->shm->complete_gen, grant->gen);

    if (p && p->pending_grant == grant)
      p->pending_grant = NULL;
    kflux_queue_pending_retirement_locked(grant, &release_list);
  }
  spin_unlock_irqrestore(&kflux_pending_lock, flags);

  kflux_release_pending_list(&release_list);

  /*
   * Keep a core dispatch in `wait` until the backend generation is known to
   * have terminalized. HyperFlux can race a cancel with a target thread that
   * just consumed the original pending grant. If no
   * pending grant was found but the requested tid is now the local running
   * task, report OK for the cancel generation so Fluxion reconciles the late
   * activation instead of rolling back a running vCPU.
   */
  already_running = tid > 0 && p->running_task &&
                    task_pid_nr(p->running_task) == tid;
  WRITE_ONCE(shm->status,
             already_running ? KFLUX_STATUS_OK : KFLUX_STATUS_CANCELLED);
  WRITE_ONCE(shm->pending_tid, 0);
  smp_store_release(&shm->complete_gen, cancel_gen);

  return found ? 0 : -ENOENT;
}

/*
 * kflux_cleanup_core - Release the current running task on this core
 *
 * Drops the get_task_struct() reference acquired during activation.
 */
static void kflux_cleanup_core(struct kflux_percpu *p) {
  if (p->running_task) {
    put_task_struct(p->running_task);
    p->running_task = NULL;
  }
}

static unsigned int kflux_waiter_bucket(pid_t tid) {
  u32 h = (u32)tid * 2654435761U;

  return h % KFLUX_MAX_CORES;
}

static void kflux_publish_parked_waiter(pid_t tid) {
  unsigned int start, i, idx;
  struct kflux_shm_core *bucket;
  s32 old;

  if (unlikely(!kflux_shm || tid <= 0))
    return;

  start = kflux_waiter_bucket(tid);
  for (i = 0; i < KFLUX_MAX_CORES; i++) {
    idx = (start + i) % KFLUX_MAX_CORES;
    bucket = &kflux_shm[idx];
    old = READ_ONCE(bucket->parked_tid);
    if (old == tid) {
      WRITE_ONCE(bucket->parked_epoch, READ_ONCE(bucket->parked_epoch) + 1);
      return;
    }
    if (old != 0)
      continue;
    if (cmpxchg(&bucket->parked_tid, 0, tid) == 0) {
      WRITE_ONCE(bucket->parked_epoch, READ_ONCE(bucket->parked_epoch) + 1);
      return;
    }
  }
}

static void kflux_clear_parked_waiter(pid_t tid) {
  unsigned int start, i, idx;
  struct kflux_shm_core *bucket;

  if (unlikely(!kflux_shm || tid <= 0))
    return;

  start = kflux_waiter_bucket(tid);
  for (i = 0; i < KFLUX_MAX_CORES; i++) {
    idx = (start + i) % KFLUX_MAX_CORES;
    bucket = &kflux_shm[idx];
    if (READ_ONCE(bucket->parked_tid) == tid &&
        cmpxchg(&bucket->parked_tid, tid, 0) == tid) {
      WRITE_ONCE(bucket->parked_epoch, READ_ONCE(bucket->parked_epoch) + 1);
      return;
    }
  }
}

/*
 * kflux_do_activate - Pin a task to this core and wake it
 *
 * This is the core actuation function, replacing the userspace
 * sched_setaffinity syscall with direct kernel API calls:
 * - cpumask_of(core) for zero-alloc pinning (no GFP_KERNEL)
 * - wake_up_process() if the task is sleeping
 * - get_task_struct() for proper reference counting
 *
 * Latency: <1μs vs ~5μs for sched_setaffinity syscall
 *
 * NOTE: Unlike the prior version, this does NOT write to remote per-CPU
 * state. A bound worker calls this on the local core.
 * The ioctl path also calls this but per-CPU state is only updated
 * from the target CPU worker.
 */
static int kflux_do_activate(struct kflux_shm_core *shm, struct kflux_percpu *p,
                             unsigned int core) {
  struct task_struct *t;
  pid_t tid = shm->vcpu_tid;
  unsigned int gen = smp_load_acquire(&shm->gen);
  int ret;

  if (unlikely(core >= nr_cpu_ids || !cpu_online(core))) {
    shm->status = KFLUX_STATUS_ERR_CORE;
    smp_store_release(&shm->complete_gen, gen);
    return -EINVAL;
  }

  /* Release any previous task tracked on this core. */
  kflux_cleanup_core(p);

  if (unlikely(tid == 0)) {
    shm->status = KFLUX_STATUS_OK;
    shm->pending_tid = 0;
    smp_store_release(&shm->complete_gen, gen);
    return 0;
  }

  rcu_read_lock();
  t = kflux_lookup_task(tid);
  if (unlikely(!t)) {
    rcu_read_unlock();
    shm->status = KFLUX_STATUS_ERR_TID;
    smp_store_release(&shm->complete_gen, gen);
    return -ESRCH;
  }

  /*
   * Guard: only activate tasks that are actually kflux-parked.
   * Prevents double-dispatch and hijacking non-kflux tasks.
   */
  {
    unsigned long flags;
    bool already_running;

    raw_spin_lock_irqsave(&t->pi_lock, flags);
    already_running = t->on_cpu || t->__state == TASK_WAKING ||
                      task_is_running(t) || !try_mark_task_unparked(t);
    raw_spin_unlock_irqrestore(&t->pi_lock, flags);
    if (unlikely(already_running)) {
      ret = kflux_queue_pending_activate(shm, p, t, tid, core, gen);
      rcu_read_unlock();
      return ret;
    }
  }

  /*
   * Pin to the target core using cpumask_of() — a pre-allocated static per-CPU
   * mask. No dynamic allocation, safe with IRQs disabled.
   */
  ret = set_cpus_allowed_ptr(t, cpumask_of(core));
  if (unlikely(ret)) {
    mark_task_parked(t);
    rcu_read_unlock();
    shm->status = KFLUX_STATUS_ERR_PERM;
    smp_store_release(&shm->complete_gen, gen);
    return ret;
  }

  /* Take a reference while this per-CPU slot owns the task. */
  get_task_struct(t);
  p->running_task = t;

  /* Wake the task if it's sleeping (e.g., parked on KFLUX_IOC_PARK) */
  wake_up_process(t);
  rcu_read_unlock();

  shm->status = KFLUX_STATUS_OK;
  shm->pending_tid = 0;
  smp_store_release(&shm->complete_gen, gen);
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
 * target CPU worker processes the next command.
 */
static int kflux_do_deactivate(struct kflux_shm_core *shm,
                               struct kflux_percpu *p) {
  struct task_struct *t;
  pid_t tid = shm->vcpu_tid;
  unsigned int gen = smp_load_acquire(&shm->gen);

  rcu_read_lock();
  t = kflux_lookup_task(tid);
  if (!t) {
    rcu_read_unlock();
    shm->status = KFLUX_STATUS_ERR_TID;
    smp_store_release(&shm->complete_gen, gen);
    return -ESRCH;
  }

  /* Reset affinity to all online CPUs */
  set_cpus_allowed_ptr(t, cpu_online_mask);

  /*
   * Send SIGUSR1 to the vCPU thread to trigger a VMExit.
   * When the vCPU thread is in KVM_RUN, a signal causes it
   * to exit with EINTR, giving the VMM a chance to check
   * for park/deactivation commands.
   *
   * Skip the signal when the target is already parked inside kFlux. Such a
   * task is not in KVM_RUN, so there is no guest entry to break out of. The
   * signal would only wake the waiter, which then re-checks its ownership
   * marker and sleeps again in an uninterruptible state, and before the
   * waiter contract was tightened it could strand an accepted pending grant
   * outright. Caladan's ksched applies the same rule in
   * ksched_deliver_signal(): "if core is already idle, don't bother
   * delivering signals".
   *
   * The affinity reset above is unconditional: DEACTIVATE must release the
   * core whether or not the target is parked.
   */
  if (!kflux_task_parked_in_waiter(t))
    send_sig(SIGUSR1, t, 0);
  rcu_read_unlock();

  /* Clean up the local task reference if it matches */
  if (p && p->running_task && task_pid_nr(p->running_task) == tid) {
    kflux_cleanup_core(p);
  }

  shm->status = KFLUX_STATUS_OK;
  shm->pending_tid = 0;
  smp_store_release(&shm->complete_gen, gen);
  return 0;
}

/*
 * kflux_abort_park - Wake a parked task without granting it a core
 *
 * This is a teardown-only control path. It clears the parked ownership
 * bit so a subsequent activate cannot claim the task, then wakes the
 * thread so KFLUX_IOC_PARK returns to userspace without a core grant.
 */
static int kflux_abort_park(pid_t tid) {
  struct task_struct *t;
  unsigned long flags;
  bool was_parked;

  if (tid <= 0)
    return -EINVAL;

  rcu_read_lock();
  t = kflux_lookup_task(tid);
  if (!t) {
    rcu_read_unlock();
    return -ESRCH;
  }

  raw_spin_lock_irqsave(&t->pi_lock, flags);
  was_parked = try_mark_task_unparked(t);
  raw_spin_unlock_irqrestore(&t->pi_lock, flags);

  if (!was_parked) {
    rcu_read_unlock();
    return -EALREADY;
  }

  wake_up_process(t);
  rcu_read_unlock();
  return 0;
}

static int kflux_is_parked(pid_t tid) {
  struct task_struct *t;
  bool is_parked;

  if (tid <= 0)
    return -EINVAL;

  rcu_read_lock();
  t = kflux_lookup_task(tid);
  if (!t) {
    rcu_read_unlock();
    return -ESRCH;
  }

  is_parked = kflux_task_parked_in_waiter(t);
  rcu_read_unlock();
  return is_parked ? 1 : 0;
}

/*
 * kflux_dispatch_cmd - Dispatch a single command from a shm slot
 *
 * Always called on the LOCAL core with a valid per-CPU pointer.
 * Reads the action field and calls the appropriate handler.
 */
static void kflux_dispatch_cmd(struct kflux_shm_core *shm,
                               struct kflux_percpu *p, unsigned int core) {
  unsigned int gen = smp_load_acquire(&shm->gen);

  switch (READ_ONCE(shm->action)) {
  case KFLUX_ACT_ACTIVATE:
    kflux_do_activate(shm, p, core);
    break;
  case KFLUX_ACT_DEACTIVATE:
    kflux_do_deactivate(shm, p);
    break;
  case KFLUX_ACT_CANCEL:
    kflux_cancel_pending_for_slot(shm, p, core, READ_ONCE(shm->vcpu_tid), gen);
    break;
  case KFLUX_ACT_IDLE:
  default:
    shm->status = KFLUX_STATUS_OK;
    shm->pending_tid = 0;
    smp_store_release(&shm->complete_gen, gen);
    break;
  }
}

static int kflux_complete_pending_grant_local(struct kflux_pending_grant *grant,
                                              struct kflux_percpu *p,
                                              unsigned int core) {
  struct task_struct *t = grant->task;
  struct kflux_shm_core *shm = grant->shm;
  unsigned long flags;
  bool already_running;
  int ret = 0;

  if (unlikely(READ_ONCE(grant->cancelled) || core != grant->target_core)) {
    WRITE_ONCE(shm->status, KFLUX_STATUS_CANCELLED);
    WRITE_ONCE(shm->pending_tid, 0);
    smp_store_release(&shm->complete_gen, grant->gen);
    kflux_remove_pending_grant(grant);
    return -ECANCELED;
  }

  kflux_cleanup_core(p);

  raw_spin_lock_irqsave(&t->pi_lock, flags);
  already_running = t->on_cpu || t->__state == TASK_WAKING ||
                    task_is_running(t) || !try_mark_task_unparked(t);
  raw_spin_unlock_irqrestore(&t->pi_lock, flags);

  if (unlikely(already_running)) {
    WRITE_ONCE(shm->status, KFLUX_STATUS_PENDING_WAITER);
    return -EAGAIN;
  }

  ret = set_cpus_allowed_ptr(t, cpumask_of(core));
  if (unlikely(ret)) {
    mark_task_parked(t);
    WRITE_ONCE(shm->status, KFLUX_STATUS_ERR_PERM);
    smp_store_release(&shm->complete_gen, grant->gen);
    kflux_remove_pending_grant(grant);
    return ret;
  }

  get_task_struct(t);
  p->running_task = t;
  wake_up_process(t);

  WRITE_ONCE(shm->pending_tid, 0);
  WRITE_ONCE(shm->status, KFLUX_STATUS_OK);
  smp_store_release(&shm->complete_gen, grant->gen);
  kflux_remove_pending_grant(grant);
  return 0;
}

/*
 * Complete an armed waiter handoff from schedulable target-CPU context.
 *
 * The source waiter can still be on-CPU immediately after it arms the target.
 * In that case, retry after one scheduler tick so cancellation and unrelated
 * commands can run on the same bound workqueue between attempts.
 */
static void kflux_pending_grant_workfn(struct work_struct *work) {
  struct kflux_pending_grant *grant =
      container_of(to_delayed_work(work), struct kflux_pending_grant,
                   dispatch_work);
  unsigned int cpu = grant->target_core;
  struct kflux_percpu *p;
  unsigned long flags;
  bool claimed = false;
  int ret;

  if (unlikely(!READ_ONCE(kflux_initialized)))
    goto out;

  if (unlikely(cpu >= KFLUX_MAX_CORES || cpu >= nr_cpu_ids ||
               !cpu_online(cpu) || raw_smp_processor_id() != cpu)) {
    WRITE_ONCE(grant->cancelled, true);
    WRITE_ONCE(grant->shm->status, KFLUX_STATUS_ERR_CORE);
    WRITE_ONCE(grant->shm->pending_tid, 0);
    smp_store_release(&grant->shm->complete_gen, grant->gen);
    kflux_remove_pending_grant(grant);
    goto out;
  }

  p = this_cpu_ptr(&kp);
  if (unlikely(READ_ONCE(grant->cancelled))) {
    if (p->pending_grant == grant)
      p->pending_grant = NULL;
    if (smp_load_acquire(&grant->shm->complete_gen) != grant->gen) {
      WRITE_ONCE(grant->shm->status, KFLUX_STATUS_CANCELLED);
      WRITE_ONCE(grant->shm->pending_tid, 0);
      smp_store_release(&grant->shm->complete_gen, grant->gen);
    }
    kflux_remove_pending_grant(grant);
    goto out;
  }

  if (p->pending_grant != grant) {
    if (p->pending_grant)
      goto retry;

    spin_lock_irqsave(&kflux_pending_lock, flags);
    if (!grant->cancelled && !list_empty(&grant->node) && !grant->armed) {
      grant->armed = true;
      claimed = true;
    }
    spin_unlock_irqrestore(&kflux_pending_lock, flags);

    if (claimed)
      p->pending_grant = grant;
    else
      goto retry;
  }

  ret = kflux_complete_pending_grant_local(grant, p, cpu);
  if (ret == -EAGAIN) {
retry:
    if (likely(queue_delayed_work_on(cpu, kflux_dispatch_wq,
                                     &grant->dispatch_work, 1)))
      return;

    WRITE_ONCE(grant->cancelled, true);
    WRITE_ONCE(grant->shm->status, KFLUX_STATUS_CANCELLED);
    WRITE_ONCE(grant->shm->pending_tid, 0);
    smp_store_release(&grant->shm->complete_gen, grant->gen);
    kflux_remove_pending_grant(grant);
  }
  if (p->pending_grant == grant)
    p->pending_grant = NULL;

out:
  kflux_pending_grant_put(grant);
}

/*
 * Run a scheduling command on a bound worker for the target CPU. Affinity
 * changes can sleep and therefore must never execute in cpuidle or IPI
 * context.
 */
static void kflux_dispatch_workfn(struct work_struct *work) {
  struct kflux_dispatch_work *dispatch =
      container_of(work, struct kflux_dispatch_work, work);
  unsigned int cpu = dispatch->core;
  struct kflux_percpu *p;
  struct kflux_shm_core *s;
  unsigned int gen;

  if (unlikely(!READ_ONCE(kflux_initialized)))
    goto out;

  if (unlikely(cpu >= KFLUX_MAX_CORES || cpu >= nr_cpu_ids ||
               !cpu_online(cpu) || raw_smp_processor_id() != cpu)) {
    if (cpu < KFLUX_MAX_CORES) {
      s = &kflux_shm[cpu];
      gen = smp_load_acquire(&s->gen);
      WRITE_ONCE(s->status, KFLUX_STATUS_ERR_CORE);
      smp_store_release(&s->complete_gen, gen);
    }
    goto out;
  }

  p = this_cpu_ptr(&kp);
  s = &kflux_shm[cpu];

  gen = smp_load_acquire(&s->gen);
  if (gen != p->last_gen) {
    p->last_gen = gen;
    kflux_dispatch_cmd(s, p, cpu);
    WRITE_ONCE(s->busy, p->running_task != NULL);
    smp_store_release(&s->last_gen, gen);
  }

out:
  return;
}

static int kflux_queue_dispatch_work(unsigned int cpu) {
  struct kflux_dispatch_work *dispatch;

  if (cpu >= KFLUX_MAX_CORES || !cpu_online(cpu))
    return -EINVAL;
  dispatch = per_cpu_ptr(&kflux_dispatch, cpu);
  queue_work_on(cpu, kflux_dispatch_wq, &dispatch->work);
  return 0;
}

static void kflux_arm_pending_grant_on_target(void *info) {
  struct kflux_pending_grant *grant = info;
  struct kflux_percpu *p = this_cpu_ptr(&kp);

  if (unlikely(READ_ONCE(grant->cancelled)))
    return;
  if (unlikely(p->pending_grant && p->pending_grant != grant)) {
    WRITE_ONCE(grant->cancelled, true);
    return;
  }
  p->pending_grant = grant;
}

/*
 * kflux_mwait_on_addr - Power-efficient wait for a memory address to change
 *
 * Uses MONITOR and MWAIT instructions to put the processor into a low-power
 * state until the memory location @addr is modified. If the hardware does
 * not support MWAIT, it falls back to a short busy-loop.
 *
 * Must be called with interrupts disabled to prevent race conditions
 * between the monitor setup and the actual wait.
 *
 * Returns the current value after one bounded wait attempt.
 */
static unsigned int __cpuidle kflux_mwait_on_addr(const unsigned int *addr,
                                        unsigned int hint, unsigned int val) {
  unsigned int cur;
  size_t i;

  /* cpuidle annotates IRQs enabled while hardware IF remains clear. */
  if (IS_ENABLED(CONFIG_PROVE_LOCKING))
    WARN_ON_ONCE(!irqs_disabled());

  if (!has_mwait) {
    for (i = 0; i < 10; i++) {
      cur = READ_ONCE(*addr);
      if (cur != val)
        return cur;
      cpu_relax();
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
 * Runs ON each idle core, using raw_cpu_ptr() for per-CPU state access.
 *
 * Only the wait runs with RCU idle. After restoring RCU tracking, queue the
 * preallocated target-CPU work item. The worker may sleep while changing task
 * affinity; the idle callback must not execute that operation itself.
 */
static int __cpuidle kflux_idle(struct cpuidle_device *dev,
                                struct cpuidle_driver *drv, int index) {
  struct kflux_percpu *p;
  struct kflux_shm_core *s;
  unsigned int gen, hint;
  int cpu;

  /* This state manages RCU transitions around the wait itself. */
  if (IS_ENABLED(CONFIG_PROVE_LOCKING))
    WARN_ON_ONCE(!irqs_disabled());

  /* cpuidle disables preemption, so the callback cannot migrate. */
  cpu = raw_smp_processor_id();
  p = raw_cpu_ptr(&kp);

  /* Guard: if cpu >= KFLUX_MAX_CORES, just do a normal idle */
  if (unlikely(cpu >= KFLUX_MAX_CORES))
    return index;

  s = &kflux_shm[cpu];

  gen = smp_load_acquire(&s->gen);
  if (gen != p->last_gen || p->pending_grant) {
    WRITE_ONCE(s->busy, 1);
    goto out;
  }

  WRITE_ONCE(s->busy, p->running_task != NULL);
  hint = p->running_task ? 0 : READ_ONCE(s->mwait_hint);
  ct_cpuidle_enter();
  kflux_mwait_on_addr(&s->gen, hint, p->last_gen);
  ct_cpuidle_exit();

out:
  if (smp_load_acquire(&s->gen) != READ_ONCE(p->last_gen))
    kflux_queue_dispatch_work(cpu);
  /* MWAIT interrupt-break wakeups must not leak IRQ state to cpuidle. */
  if (unlikely(!irqs_disabled()))
    raw_local_irq_disable();
  return index;
}

/*
 * kflux_cpuidle_hijack - Replace the system idle handler with kflux_idle
 *
 * Replaces cpuidle_driver.states[0].enter with our handler and forces
 * state_count=1 so only our state is used. Backs up the original state for
 * restoration on module unload.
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
  drv->states[0].flags = CPUIDLE_FLAG_RCU_IDLE;
  drv->state_count = 1;
  try_module_get(drv->owner);
  cpuidle_resume_and_unlock();
  WRITE_ONCE(cpuidle_hijacked, true);

  pr_info("kflux: cpuidle hijack installed (driver: %s)\n", drv->name);
  return 0;
}

static void __exit kflux_cpuidle_unhijack(void) {
  struct cpuidle_driver *drv;

  if (!READ_ONCE(cpuidle_hijacked))
    return;

  drv = cpuidle_get_driver();
  if (!drv)
    return;

  cpuidle_pause_and_lock();
  drv->states[0] = backup_idle_state;
  drv->state_count = backup_state_count;
  module_put(drv->owner);
  cpuidle_resume_and_unlock();
  WRITE_ONCE(cpuidle_hijacked, false);

  pr_info("kflux: cpuidle unhijacked\n");
}

/*
 * kflux_deliver_signal - deliver a staged signal to this core's occupant
 *
 * Runs on the target core with the local per-CPU state, so "who owns this
 * core" is read directly instead of being sampled from another CPU. Caller
 * must have established that the staged request is still current.
 *
 * p->running_task holds a get_task_struct() reference for as long as the slot
 * owns the task, so the task cannot disappear underneath us.
 */
static int kflux_deliver_signal(struct kflux_percpu *p, unsigned int signum) {
  struct task_struct *t = p->running_task;

  /*
   * The core has no occupant. Either it was never granted a task or the task
   * released it in kflux_park()/kflux_cleanup_core() before this IPI landed.
   * There is no guest entry to break out of, so drop the request. This is
   * the guard that makes signalling a parked waiter structurally impossible:
   * a task that reaches the waiter clears itself from running_task first.
   */
  if (!t)
    return 0;

  if (unlikely(signum == 0 || signum >= _NSIG))
    return -EINVAL;

  /*
   * Defence in depth. The invariant above already implies a tracked occupant
   * is not parked, because every path that installs running_task consumes
   * PF_KFLUX_PARKED first. Re-check anyway so the guarantee is structural
   * rather than argued. pi_lock is only ever taken with IRQs disabled, and
   * this handler runs from an IPI with IRQs disabled, so it cannot deadlock
   * against a holder on this CPU.
   */
  if (unlikely(kflux_task_parked_in_waiter(t)))
    return 0;

  return send_sig(signum, t, 0);
}

/*
 * kflux_ipi_handler - IPI handler invoked on target cores
 *
 * The IPI itself still forces a VMExit on a core running in guest mode. On top
 * of that it drains a core-addressed signal request staged by Fluxion.
 *
 * A request carries the generation of the owner that the core had processed
 * when userspace published the interrupt. Delivering it only while that
 * generation remains current makes a later dispatch cancel the signal, even
 * if userspace had already prepublished that later dispatch before requesting
 * the interrupt. Caladan's ksched_ipi() applies the same generation gate.
 *
 * The request is consumed whether or not it was delivered. An interrupt is a
 * point-in-time statement about the core's occupant, so a request that no
 * longer matches is discarded rather than left armed to fire from an unrelated
 * IPI later. Fluxion re-stages if it still wants the interrupt.
 */
static void kflux_ipi_handler(void *unused) {
  struct kflux_percpu *p;
  struct kflux_shm_core *s;
  unsigned int sig;
  int cpu;

  cpu = get_cpu();
  if (unlikely(!kflux_shm || cpu >= KFLUX_MAX_CORES)) {
    put_cpu();
    return;
  }

  p = this_cpu_ptr(&kp);
  s = &kflux_shm[cpu];

  sig = smp_load_acquire(&s->sig);
  if (sig != 0) {
    if (likely(sig == p->last_gen))
      kflux_deliver_signal(p, READ_ONCE(s->signum));

    /*
     * Consume with a compare-exchange rather than a blind store. Fluxion can
     * arm a fresh request from another CPU between the load above and here;
     * clearing unconditionally would drop it on the floor and lose a VMExit
     * nudge. On failure the new request stays armed for the IPI that
     * accompanied it. IPI handlers on this CPU are serialised, so that IPI
     * cannot have already run.
     */
    cmpxchg(&s->sig, sig, 0);
  }

  put_cpu();
}

struct kflux_core_signal_call {
  unsigned int processed_generation;
  unsigned int signal_number;
  pid_t expected_tid;
  int status;
};

static void kflux_ipi_signal_core(void *info) {
  struct kflux_core_signal_call *call = info;
  struct kflux_percpu *p = this_cpu_ptr(&kp);

  if (unlikely(call->processed_generation != p->last_gen)) {
    call->status = -ESTALE;
    return;
  }
  if (!p->running_task ||
      task_pid_nr(p->running_task) != call->expected_tid) {
    call->status = -ESTALE;
    return;
  }

  call->status = kflux_deliver_signal(p, call->signal_number);
}

static int
kflux_signal_core(struct kflux_core_signal_req __user *user_request) {
  struct kflux_core_signal_req request;
  struct kflux_core_signal_call call;
  int ret;

  if (copy_from_user(&request, user_request, sizeof(request)))
    return -EFAULT;
  if (request.expected_tid <= 0 || !request.processed_generation ||
      !request.signal_number || request.signal_number >= _NSIG)
    return -EINVAL;
  if (request.core_id >= KFLUX_MAX_CORES ||
      request.core_id >= nr_cpu_ids || !cpu_online(request.core_id))
    return -ENODEV;

  call.processed_generation = request.processed_generation;
  call.signal_number = request.signal_number;
  call.expected_tid = request.expected_tid;
  call.status = -ESTALE;

  preempt_disable();
  ret = smp_call_function_single(request.core_id, kflux_ipi_signal_core, &call,
                                 1);
  preempt_enable();
  if (ret)
    return ret;
  return call.status;
}

/*
 * kflux_send_ipi_batch - Send IPIs to a batch of cores
 *
 * Sends IPIs to cores specified by a bitmask. Useful for triggering VMExits on
 * multiple vCPUs simultaneously (e.g., for broadcast preemption), and for
 * draining each core's staged signal request via kflux_ipi_handler().
 */
static int kflux_send_ipi_batch(struct kflux_intr_req __user *ureq) {
  struct kflux_intr_req req;
  struct cpumask *mask;
  unsigned int cpu;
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

  for_each_cpu(cpu, mask) {
    ret = kflux_queue_dispatch_work(cpu);
    if (ret)
      goto out;
  }

  /* Send IPI to each target core without waiting for handler completion. */
  preempt_disable();
  smp_call_function_many(mask, kflux_ipi_handler, NULL, 0);
  preempt_enable();

out:
  kfree(mask);
  return ret;
}

/*
 * kflux_mmap - Map shared memory region to userspace
 *
 * This allows Fluxion (userspace VMM) to directly write commands
 * and read results without any syscall overhead.
 */
static int kflux_mmap(struct file *file, struct vm_area_struct *vma) {
  if (!kflux_has_admin_access()) {
    pr_err("kflux (mmap): not enough permission.\n");
    return -EACCES;
  }

  if (!kflux_shm) {
    pr_err("kflux (mmap): shared memory not initialized.\n");
    return -ENOMEM;
  }

  return remap_vmalloc_range(vma, (void *)kflux_shm, vma->vm_pgoff);
}

/*
 * kflux_park - Release the local owner before sleeping
 *
 * An exact same-task activation may complete locally. Other commands execute
 * on the bound worker after this task releases ownership and enters its waiter.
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

#ifdef DEBUG
  pr_info("kflux (park): cpu %d, tid %d, running_task %p\n", cpu, current->pid,
          p->running_task);
#endif

  if (unlikely(cpu >= KFLUX_MAX_CORES)) {
    put_cpu();
    return -EINVAL;
  }

  s = &kflux_shm[cpu];

  if (unlikely(signal_pending(current))) {
    put_cpu();
    return -EINTR;
  }

  /* If we were not the tracked task, enter the waiter directly. */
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
    s->pending_tid = 0;
    p->last_gen = gen;
    smp_store_release(&s->complete_gen, gen);
    smp_store_release(&s->last_gen, gen);
    put_cpu();
    return cpu;
  }

  kflux_cleanup_core(p);

park:
  /* Sleep until woken by kflux_do_activate */
  __set_current_state(TASK_INTERRUPTIBLE);
  mark_task_parked(current);
  kflux_publish_parked_waiter(task_pid_nr(current));
  {
    bool cpu_released = false;
    struct kflux_pending_grant *grant = kflux_take_pending_for_current(current);

    if (grant) {
      if (grant->target_core == cpu) {
        /*
         * The waiter is still on-CPU, so completing the grant here would
         * necessarily observe it as running. Arm local delayed work and
         * sleep through the same handoff used for a remote target.
         */
        kflux_arm_pending_grant_on_target(grant);
        put_cpu();
        cpu_released = true;
      } else if (grant->target_core >= nr_cpu_ids ||
                 !cpu_online(grant->target_core)) {
        WRITE_ONCE(grant->cancelled, true);
        WRITE_ONCE(grant->shm->status, KFLUX_STATUS_ERR_CORE);
        WRITE_ONCE(grant->shm->pending_tid, 0);
        smp_store_release(&grant->shm->complete_gen, grant->gen);
        kflux_remove_pending_grant(grant);
        kflux_pending_grant_put(grant);
        kflux_clear_parked_waiter(task_pid_nr(current));
        __set_current_state(TASK_RUNNING);
        put_cpu();
        return -EINTR;
      } else {
        put_cpu();
        cpu_released = true;
        if (smp_call_function_single(grant->target_core,
                                     kflux_arm_pending_grant_on_target, grant,
                                     1))
          WRITE_ONCE(grant->cancelled, true);
      }

      if (READ_ONCE(grant->cancelled)) {
        WRITE_ONCE(grant->cancelled, true);
        WRITE_ONCE(grant->shm->status, KFLUX_STATUS_CANCELLED);
        WRITE_ONCE(grant->shm->pending_tid, 0);
        smp_store_release(&grant->shm->complete_gen, grant->gen);
        kflux_remove_pending_grant(grant);
        kflux_pending_grant_put(grant);
        kflux_clear_parked_waiter(task_pid_nr(current));
        __set_current_state(TASK_RUNNING);
        return -EINTR;
      }
      kflux_pending_grant_put(grant);
    }

    if (!cpu_released)
      put_cpu();
  }

  for (;;) {
    unsigned long flags;
    bool still_parked;

    schedule();
    __set_current_state(TASK_RUNNING);

    cpu = get_cpu();
    p = this_cpu_ptr(&kp);
    if (likely(p->running_task == current)) {
      kflux_clear_parked_waiter(task_pid_nr(current));
      put_cpu();
      return cpu;
    }
    put_cpu();

    /*
     * A signal can wake TASK_INTERRUPTIBLE after waiter publication but
     * before an exact activation is consumed. Keep the task inside kFlux
     * while it still owns the parked marker. An activation that observed the
     * runnable task has queued a pending grant; once this task sleeps again,
     * the target-core dispatch can claim it safely. KFLUX_IOC_ABORT_PARK
     * clears the marker before waking the task and therefore remains the only
     * no-grant exit from this wait.
     *
     * Set the state before inspecting the marker so an abort racing this
     * check cannot lose its wakeup.
     */
    __set_current_state(TASK_UNINTERRUPTIBLE);
    raw_spin_lock_irqsave(&current->pi_lock, flags);
    still_parked = (current->flags & PF_KFLUX_PARKED) != 0;
    raw_spin_unlock_irqrestore(&current->pi_lock, flags);
    if (still_parked)
      continue;

    __set_current_state(TASK_RUNNING);
    kflux_clear_parked_waiter(task_pid_nr(current));
    return -EINTR;
  }
}

/*
 * kflux_start - Bootstrap attach path for cold vCPU threads.
 *
 * Cold vCPU threads call KFLUX_IOC_START before their first KVM_RUN.
 * The waiter contract is identical to kflux_park(); the distinction is
 * only the startup phase in which userspace invokes it.
 */
static long kflux_start(void) { return kflux_park(); }

/*
 * kflux_ioctl - Handle ioctl commands from userspace
 */
static long kflux_ioctl(struct file *file, unsigned int cmd,
                        unsigned long arg) {
  pid_t tid;

  if (unlikely(_IOC_TYPE(cmd) != KFLUX_MAGIC))
    return -ENOTTY;
  if (unlikely(_IOC_NR(cmd) > KFLUX_IOC_MAXNR))
    return -ENOTTY;

  switch (cmd) {

  case KFLUX_IOC_START:
    /*
     * Bootstrap attach: cold vCPU threads park here before first KVM_RUN.
     * Once the host grants a core, the thread resumes on that CPU.
     */
    return kflux_start();

  case KFLUX_IOC_PARK:
    /*
     * Self-dispatch next task and park.
     * This is the steady-state waiter path after guest-driven Yield/ParkAck.
     * Returns CPU id (>= 0) on successful wakeup, -EINTR on signal.
     */
    return kflux_park();

  case KFLUX_IOC_INTR:
    if (!kflux_has_admin_access())
      return -EACCES;
    return kflux_send_ipi_batch((struct kflux_intr_req __user *)arg);

  case KFLUX_IOC_GET_API_VER:
    return KFLUX_API_VERSION;

  case KFLUX_IOC_GETTID:
    return current->pid;

  case KFLUX_IOC_ABORT_PARK:
    if (!kflux_has_admin_access())
      return -EACCES;
    tid = (pid_t)arg;
    return kflux_abort_park(tid);

  case KFLUX_IOC_IS_PARKED:
    tid = (pid_t)arg;
    return kflux_is_parked(tid);

  case KFLUX_IOC_SIGNAL_CORE:
    if (!kflux_has_admin_access())
      return -EACCES;
    return kflux_signal_core((struct kflux_core_signal_req __user *)arg);

  default:
    return -ENOTTY;
  }
}

static int kflux_open(struct inode *inode, struct file *file) { return 0; }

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
 * Uses vmalloc_user(), which provides:
 * - Page-aligned allocation suitable for mmap to userspace
 * - Normal cached memory (no need for pgprot_noncached)
 * - Compatible with remap_vmalloc_range()
 */
static int kflux_init_shm(void) {
  unsigned long total_size;
  int i;

  total_size = sizeof(struct kflux_shm_core) * KFLUX_MAX_CORES;

  kflux_shm = (struct kflux_shm_core *)vmalloc_user(total_size);
  if (!kflux_shm) {
    pr_err("kflux: failed to allocate shared memory (%lu bytes)\n", total_size);
    return -ENOMEM;
  }

  memset(kflux_shm, 0, total_size);
  /*
   * A zero-filled slot would otherwise look schedulable to Fluxion before the
   * local CPU has ever run kflux_idle(). Keep every slot busy until its owning
   * CPU explicitly clears it from the idle path.
   */
  for (i = 0; i < KFLUX_MAX_CORES; i++)
    WRITE_ONCE(kflux_shm[i].busy, 1);

  pr_info("kflux: allocated %lu bytes for shared memory (vmalloc_user)\n",
          total_size);
  return 0;
}

static int __init kflux_init(void) {
  int ret, cpu;

#ifdef KFLUX_TEST_MODE
  pr_warn("kflux: built with KFLUX_TEST_MODE, CAP_SYS_ADMIN checks bypassed\n");
#endif

  has_mwait = cpu_has(&boot_cpu_data, X86_FEATURE_MWAIT);
  if (!has_mwait)
    pr_warn("kflux: MWAIT not available, using bounded cpu_relax fallback\n");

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

  kflux_dispatch_wq = alloc_workqueue("kflux_dispatch", 0, 1);
  if (!kflux_dispatch_wq) {
    ret = -ENOMEM;
    goto err_workqueue;
  }

  for_each_possible_cpu(cpu) {
    struct kflux_dispatch_work *dispatch = per_cpu_ptr(&kflux_dispatch, cpu);
    dispatch->core = cpu;
    INIT_WORK(&dispatch->work, kflux_dispatch_workfn);
  }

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

err_workqueue:
  vfree(kflux_shm);
  kflux_shm = NULL;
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
  struct kflux_pending_grant *grant, *tmp;
  LIST_HEAD(release_list);
  unsigned long flags;

  kflux_initialized = false;

  /* Restore the original cpuidle handler before freeing shm */
  kflux_cpuidle_unhijack();

  flush_workqueue(kflux_dispatch_wq);

  spin_lock_irqsave(&kflux_pending_lock, flags);
  list_for_each_entry_safe(grant, tmp, &kflux_pending_grants, node) {
    WRITE_ONCE(grant->cancelled, true);
    kflux_queue_pending_retirement_locked(grant, &release_list);
  }
  spin_unlock_irqrestore(&kflux_pending_lock, flags);
  kflux_release_pending_list(&release_list);
  destroy_workqueue(kflux_dispatch_wq);
  kflux_dispatch_wq = NULL;

  /* Clean up per-CPU task references. */
  for_each_online_cpu(cpu) {
    p = per_cpu_ptr(&kp, cpu);
    if (p->running_task)
      put_task_struct(p->running_task);
    p->running_task = NULL;
    p->pending_grant = NULL;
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
