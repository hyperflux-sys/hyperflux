pub mod runtime {
    pub fn active_vcpus() -> usize {
        crate::thread::available_parallelism()
    }

    pub fn max_vcpus() -> usize {
        crate::thread::MAX_SUPPORTED_VCPUS
    }
}

pub mod advisory {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum TaskClass {
        Default,
        LatencySensitive,
        Background,
    }

    impl From<TaskClass> for crate::thread::TaskClass {
        fn from(value: TaskClass) -> Self {
            match value {
                TaskClass::Default => crate::thread::TaskClass::Default,
                TaskClass::LatencySensitive => crate::thread::TaskClass::LatencySensitive,
                TaskClass::Background => crate::thread::TaskClass::Background,
            }
        }
    }

    impl From<crate::thread::TaskClass> for TaskClass {
        fn from(value: crate::thread::TaskClass) -> Self {
            match value {
                crate::thread::TaskClass::LatencySensitive => TaskClass::LatencySensitive,
                crate::thread::TaskClass::Background => TaskClass::Background,
                crate::thread::TaskClass::Default => TaskClass::Default,
            }
        }
    }

    pub fn task_class() -> TaskClass {
        crate::sched::current_task_class().into()
    }

    pub fn set_task_class(class: TaskClass) {
        crate::sched::set_current_task_class(class.into());
    }

    pub fn parallelism_hint() -> usize {
        crate::sched::current_parallelism_hint()
    }

    pub fn set_parallelism_hint(hint: usize) {
        crate::sched::set_current_parallelism_hint(hint);
    }

    pub struct BurstGuard {
        previous_class: TaskClass,
        previous_hint: usize,
    }

    impl Drop for BurstGuard {
        fn drop(&mut self) {
            set_task_class(self.previous_class);
            set_parallelism_hint(self.previous_hint);
        }
    }

    pub fn burst_scope() -> BurstGuard {
        let previous_class = task_class();
        let previous_hint = parallelism_hint();
        set_task_class(TaskClass::LatencySensitive);
        set_parallelism_hint(previous_hint.max(1));
        BurstGuard {
            previous_class,
            previous_hint,
        }
    }
}

pub mod experimental {
    pub use crate::metrics::{MetricsWriter, cpuid_has_rdtscp, read_tsc_serialized, record_probe};
    pub use crate::sched::{TestProbeEvent, configure_test_probe_port, emit_test_probe_event};

    pub fn current_vcpu_id() -> usize {
        crate::sched::get_vcpu_id()
    }

    pub mod heap {
        pub use crate::heap::{FluxHeapAllocator, HEAP_ALLOCATOR};
        pub use crate::page_alloc::PAGE_ALLOCATOR;
        pub use crate::slab::slab_alloc;
    }

    pub mod runtime {
        pub use crate::allocator::STACK_ALLOCATOR;
        pub use crate::percpu::{get_percpu, preempt_disable, preempt_enable};
        pub use crate::sched::init_scheduler;
    }
}
