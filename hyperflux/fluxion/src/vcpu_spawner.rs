//! Dedicated helper for cold vCPU thread creation.
//!
//! Linux inherits a parent's CPU affinity mask across `clone`. Fluxion keeps
//! its control and dataplane threads pinned to service cores, so cold boot uses
//! this helper as the parent for vCPU thread birth. The helper is
//! allowed to move across the VM core pool; returned `JoinHandle`s remain owned
//! by `ManagedVm` so shutdown semantics stay unchanged.

use std::io;
use std::sync::mpsc;
use std::thread::{self, JoinHandle};

use tracing::{debug, warn};

use crate::topology::set_thread_affinity_to_cores;

type VcpuThreadJob = Box<dyn FnOnce() + Send + 'static>;

pub struct VcpuThreadSpec {
    name: String,
    stack_size: Option<usize>,
    job: VcpuThreadJob,
}

impl VcpuThreadSpec {
    pub fn new(name: String, job: impl FnOnce() + Send + 'static) -> Self {
        Self::new_with_stack_size(name, None, job)
    }

    pub fn new_with_stack_size(
        name: String,
        stack_size: Option<usize>,
        job: impl FnOnce() + Send + 'static,
    ) -> Self {
        Self {
            name,
            stack_size,
            job: Box::new(job),
        }
    }

    fn spawn(self) -> io::Result<JoinHandle<()>> {
        let Self {
            name,
            stack_size,
            job,
        } = self;
        let mut builder = thread::Builder::new().name(name);
        if let Some(stack_size) = stack_size {
            builder = builder.stack_size(stack_size);
        }
        builder.spawn(move || job())
    }
}

pub struct VcpuThreadSpawnPartialError {
    pub spawned: Vec<JoinHandle<()>>,
    pub error: io::Error,
}

pub fn spawn_vcpu_thread_specs(
    specs: Vec<VcpuThreadSpec>,
) -> Result<Vec<JoinHandle<()>>, VcpuThreadSpawnPartialError> {
    let mut handles = Vec::with_capacity(specs.len());
    for spec in specs {
        match spec.spawn() {
            Ok(handle) => handles.push(handle),
            Err(error) => {
                return Err(VcpuThreadSpawnPartialError {
                    spawned: handles,
                    error,
                });
            }
        }
    }
    Ok(handles)
}

pub enum VcpuThreadSpawnError {
    AffinityFailed {
        specs: Vec<VcpuThreadSpec>,
        error: io::Error,
    },
    HelperUnavailable {
        specs: Vec<VcpuThreadSpec>,
        error: io::Error,
    },
    HelperResponseLost(io::Error),
    SpawnFailed {
        spawned: Vec<JoinHandle<()>>,
        error: io::Error,
    },
}

enum VcpuThreadSpawnerCommand {
    Spawn {
        affinity_cores: Vec<usize>,
        specs: Vec<VcpuThreadSpec>,
        response_tx: mpsc::Sender<Result<Vec<JoinHandle<()>>, VcpuThreadSpawnError>>,
    },
    Shutdown,
}

pub struct VcpuThreadSpawner {
    tx: mpsc::Sender<VcpuThreadSpawnerCommand>,
    handle: Option<JoinHandle<()>>,
}

impl VcpuThreadSpawner {
    pub fn new(name: &str, idle_affinity_cores: &[usize]) -> io::Result<Self> {
        let (tx, rx) = mpsc::channel();
        let helper_name = name.to_string();
        let initial_affinity = normalize_cores(idle_affinity_cores);
        let handle = thread::Builder::new()
            .name(helper_name.clone())
            .spawn(move || {
                helper_loop(&helper_name, initial_affinity, rx);
            })?;
        Ok(Self {
            tx,
            handle: Some(handle),
        })
    }

    pub fn spawn_with_affinity(
        &self,
        affinity_cores: &[usize],
        specs: Vec<VcpuThreadSpec>,
    ) -> Result<Vec<JoinHandle<()>>, VcpuThreadSpawnError> {
        let affinity_cores = normalize_cores(affinity_cores);
        if affinity_cores.is_empty() {
            return Err(VcpuThreadSpawnError::AffinityFailed {
                specs,
                error: io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "vCPU birth affinity mask cannot be empty",
                ),
            });
        }

        let (response_tx, response_rx) = mpsc::channel();
        let request = VcpuThreadSpawnerCommand::Spawn {
            affinity_cores,
            specs,
            response_tx,
        };
        if let Err(send_error) = self.tx.send(request) {
            let specs = match send_error.0 {
                VcpuThreadSpawnerCommand::Spawn { specs, .. } => specs,
                VcpuThreadSpawnerCommand::Shutdown => unreachable!("sent spawn request"),
            };
            return Err(VcpuThreadSpawnError::HelperUnavailable {
                specs,
                error: io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "vCPU spawner helper is not running",
                ),
            });
        }

        response_rx.recv().map_err(|error| {
            VcpuThreadSpawnError::HelperResponseLost(io::Error::new(
                io::ErrorKind::BrokenPipe,
                format!("vCPU spawner helper dropped response: {error}"),
            ))
        })?
    }
}

impl Drop for VcpuThreadSpawner {
    fn drop(&mut self) {
        let _ = self.tx.send(VcpuThreadSpawnerCommand::Shutdown);
        if let Some(handle) = self.handle.take()
            && handle.join().is_err()
        {
            warn!("vCPU spawner helper thread panicked during shutdown");
        }
    }
}

fn helper_loop(
    helper_name: &str,
    initial_affinity: Vec<usize>,
    rx: mpsc::Receiver<VcpuThreadSpawnerCommand>,
) {
    let mut current_affinity = if initial_affinity.is_empty() {
        None
    } else {
        match set_thread_affinity_to_cores(0, &initial_affinity) {
            Ok(()) => {
                debug!(
                    helper = helper_name,
                    cores = ?initial_affinity,
                    "vCPU spawner helper idle affinity set"
                );
                Some(initial_affinity)
            }
            Err(error) => {
                warn!(
                    helper = helper_name,
                    cores = ?initial_affinity,
                    error = %error,
                    "failed to set vCPU spawner helper idle affinity"
                );
                None
            }
        }
    };

    while let Ok(command) = rx.recv() {
        match command {
            VcpuThreadSpawnerCommand::Spawn {
                affinity_cores,
                specs,
                response_tx,
            } => {
                let result = spawn_batch_on_helper(
                    helper_name,
                    &mut current_affinity,
                    affinity_cores,
                    specs,
                );
                let _ = response_tx.send(result);
            }
            VcpuThreadSpawnerCommand::Shutdown => break,
        }
    }
}

fn spawn_batch_on_helper(
    helper_name: &str,
    current_affinity: &mut Option<Vec<usize>>,
    affinity_cores: Vec<usize>,
    specs: Vec<VcpuThreadSpec>,
) -> Result<Vec<JoinHandle<()>>, VcpuThreadSpawnError> {
    if current_affinity.as_ref() != Some(&affinity_cores) {
        if let Err(error) = set_thread_affinity_to_cores(0, &affinity_cores) {
            return Err(VcpuThreadSpawnError::AffinityFailed { specs, error });
        }
        debug!(
            helper = helper_name,
            cores = ?affinity_cores,
            "vCPU spawner helper affinity set for batch"
        );
        *current_affinity = Some(affinity_cores);
    }

    spawn_vcpu_thread_specs(specs).map_err(|partial| VcpuThreadSpawnError::SpawnFailed {
        spawned: partial.spawned,
        error: partial.error,
    })
}

fn normalize_cores(cores: &[usize]) -> Vec<usize> {
    let mut cores = cores.to_vec();
    cores.sort_unstable();
    cores.dedup();
    cores
}

#[cfg(test)]
mod tests {
    use super::*;

    fn first_allowed_core() -> usize {
        let mut cpuset: libc::cpu_set_t = unsafe { std::mem::zeroed() };
        unsafe {
            libc::CPU_ZERO(&mut cpuset);
            assert_eq!(
                libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut cpuset,),
                0,
                "read test thread affinity"
            );
        }
        (0..libc::CPU_SETSIZE as usize)
            .find(|&core| unsafe { libc::CPU_ISSET(core, &cpuset) })
            .expect("test thread must have at least one allowed CPU")
    }

    fn expect_local_spawn(
        result: Result<Vec<JoinHandle<()>>, VcpuThreadSpawnPartialError>,
        context: &str,
    ) -> Vec<JoinHandle<()>> {
        match result {
            Ok(handles) => handles,
            Err(error) => panic!("{context}: {}", error.error),
        }
    }

    fn expect_helper_spawn(
        result: Result<Vec<JoinHandle<()>>, VcpuThreadSpawnError>,
        context: &str,
    ) -> Vec<JoinHandle<()>> {
        match result {
            Ok(handles) => handles,
            Err(VcpuThreadSpawnError::AffinityFailed { error, .. }) => {
                panic!("{context}: affinity failed: {error}")
            }
            Err(VcpuThreadSpawnError::HelperUnavailable { error, .. }) => {
                panic!("{context}: helper unavailable: {error}")
            }
            Err(VcpuThreadSpawnError::HelperResponseLost(error)) => {
                panic!("{context}: helper response lost: {error}")
            }
            Err(VcpuThreadSpawnError::SpawnFailed { error, .. }) => {
                panic!("{context}: spawn failed: {error}")
            }
        }
    }

    #[test]
    fn local_spec_spawn_returns_join_handles() {
        let (tx, rx) = mpsc::channel();
        let handles = expect_local_spawn(
            spawn_vcpu_thread_specs(vec![VcpuThreadSpec::new(
                "vcpu-spawner-local".into(),
                move || {
                    tx.send(17usize).unwrap();
                },
            )]),
            "spawn local spec",
        );
        assert_eq!(rx.recv().unwrap(), 17);
        for handle in handles {
            handle.join().expect("local spawned thread should finish");
        }
    }

    #[test]
    fn helper_spawns_batch_and_returns_join_handles() {
        let core = first_allowed_core();
        let spawner = VcpuThreadSpawner::new("vcpu-spawner-test", &[core])
            .expect("start vCPU spawner helper");
        let (tx, rx) = mpsc::channel();
        let handles = expect_helper_spawn(
            spawner.spawn_with_affinity(
                &[core],
                vec![VcpuThreadSpec::new(
                    "vcpu-spawner-child".into(),
                    move || {
                        tx.send(23usize).unwrap();
                    },
                )],
            ),
            "spawn through helper",
        );
        assert_eq!(rx.recv().unwrap(), 23);
        for handle in handles {
            handle.join().expect("helper spawned thread should finish");
        }
    }

    #[test]
    fn helper_children_inherit_requested_affinity() {
        let core = first_allowed_core();
        let spawner = VcpuThreadSpawner::new("vcpu-spawner-affinity-test", &[core])
            .expect("start vCPU spawner helper");
        let (tx, rx) = mpsc::channel();
        let handles = expect_helper_spawn(
            spawner.spawn_with_affinity(
                &[core],
                vec![VcpuThreadSpec::new(
                    "vcpu-spawner-affinity-child".into(),
                    move || {
                        let mut cpuset: libc::cpu_set_t = unsafe { std::mem::zeroed() };
                        unsafe {
                            libc::CPU_ZERO(&mut cpuset);
                            assert_eq!(
                                libc::sched_getaffinity(
                                    0,
                                    std::mem::size_of::<libc::cpu_set_t>(),
                                    &mut cpuset,
                                ),
                                0,
                                "read child affinity"
                            );
                        }
                        tx.send(unsafe { libc::CPU_ISSET(core, &cpuset) }).unwrap();
                    },
                )],
            ),
            "spawn through helper",
        );
        assert!(rx.recv().unwrap(), "child did not inherit requested core");
        for handle in handles {
            handle.join().expect("helper spawned thread should finish");
        }
    }

    #[test]
    fn helper_returns_specs_when_affinity_fails_before_spawn() {
        let core = first_allowed_core();
        let spawner = VcpuThreadSpawner::new("vcpu-spawner-fail-test", &[core])
            .expect("start vCPU spawner helper");
        let result = spawner.spawn_with_affinity(
            &[libc::CPU_SETSIZE as usize],
            vec![VcpuThreadSpec::new("vcpu-spawner-unspawned".into(), || {})],
        );
        match result {
            Err(VcpuThreadSpawnError::AffinityFailed { specs, .. }) => {
                assert_eq!(specs.len(), 1);
                let handles = expect_local_spawn(
                    spawn_vcpu_thread_specs(specs),
                    "returned specs remain spawnable",
                );
                for handle in handles {
                    handle
                        .join()
                        .expect("fallback spawned thread should finish");
                }
            }
            _ => panic!("expected affinity failure with returned specs"),
        }
    }

    #[test]
    fn local_spec_spawn_accepts_custom_stack_size() {
        let (tx, rx) = mpsc::channel();
        let handles = expect_local_spawn(
            spawn_vcpu_thread_specs(vec![VcpuThreadSpec::new_with_stack_size(
                "vcpu-spawner-stack-size".into(),
                Some(256 * 1024),
                move || {
                    tx.send(29usize).unwrap();
                },
            )]),
            "spawn local spec with stack size",
        );
        assert_eq!(rx.recv().unwrap(), 29);
        for handle in handles {
            handle
                .join()
                .expect("custom-stack spawned thread should finish");
        }
    }
}
