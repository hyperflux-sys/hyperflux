//! Turns Fluxion's running totals into rates, shares and percentiles.

use std::collections::{BTreeMap, VecDeque};

use hf_ctl::core_stats::{CoreStats, LatencyStats, VmCoreStats};

/// How far back the switching numbers look.
pub const WINDOW_NS: u64 = 10_000_000_000;
/// How many samples the charts can show.
const HISTORY: usize = 512;
/// How many samples the small chart of each VM can show.
pub const TREND: usize = 16;

pub struct Vm {
    /// Picks the VM's letter and colour, which stay the same while it lives.
    pub slot: usize,
    pub name: String,
    pub latency_critical: bool,
    pub status: String,
    pub max_cores: usize,
    pub guaranteed_cores: usize,
    /// Cores used on average since the previous sample.
    pub cores: f64,
    /// How often its vCPUs got a core, per second.
    pub grants_per_s: f64,
    pub trend: VecDeque<f64>,
}

pub struct Core {
    pub id: usize,
    /// The share of the time each VM had the core, by slot.
    pub shares: Vec<(usize, f64)>,
}

/// Cores used by each VM, by slot, at one moment.
pub struct HistoryPoint {
    pub time_ns: u64,
    pub used: Vec<(usize, f64)>,
}

/// Totals at one moment, kept to look back [`WINDOW_NS`].
struct Totals {
    time_ns: u64,
    grants: u64,
    transfers: LatencyStats,
    wakes: LatencyStats,
}

/// Core switches of one kind over the last [`WINDOW_NS`].
#[derive(Debug, PartialEq)]
pub struct Switching {
    pub per_s: f64,
    pub avg_ns: u64,
    pub p50_ns: u64,
    pub p90_ns: u64,
    pub p99_ns: u64,
}

#[derive(Default)]
pub struct Model {
    last: Option<CoreStats>,
    pub vms: BTreeMap<u64, Vm>,
    pub cores: Vec<Core>,
    pub history: VecDeque<HistoryPoint>,
    totals: VecDeque<Totals>,
    slots: Slots,
}

impl Model {
    /// What the daemon said last.
    pub fn stats(&self) -> Option<&CoreStats> {
        self.last.as_ref()
    }

    /// Cores used by all VMs.
    pub fn used(&self) -> f64 {
        // Without VMs the sum is -0.0, which would show as such.
        self.vms.values().map(|vm| vm.cores).sum::<f64>() + 0.0
    }

    /// Take a new answer from the daemon.
    pub fn update(&mut self, stats: CoreStats) {
        let restarted = self.last.as_ref().is_some_and(|last| {
            last.daemon_uuid != stats.daemon_uuid || last.time_ns >= stats.time_ns
        });
        if restarted {
            *self = Self::default();
        }
        let last = self.last.take();
        // The first answer has nothing to compare with. It shows who has each
        // core right now.
        let elapsed = last
            .as_ref()
            .map(|last| (stats.time_ns - last.time_ns) as f64);

        self.vms.retain(|id, vm| {
            let lives = stats.vms.iter().any(|new| new.id == *id);
            if !lives {
                self.slots.free(vm.slot);
            }
            lives
        });
        let mut core_ids = stats.vm_cores.clone();
        core_ids.sort_unstable();
        self.cores = core_ids
            .into_iter()
            .map(|id| Core {
                id,
                shares: Vec::new(),
            })
            .collect();

        let mut all_grants = 0;
        for new in &stats.vms {
            let old = last
                .as_ref()
                .and_then(|last| last.vms.iter().find(|old| old.id == new.id));
            let vm = self.vms.entry(new.id).or_insert_with(|| Vm {
                slot: self.slots.take(),
                name: new.name.clone(),
                latency_critical: new.priority == "latency_critical",
                status: String::new(),
                max_cores: new.max_cores,
                guaranteed_cores: new.guaranteed_cores,
                cores: 0.0,
                grants_per_s: 0.0,
                trend: VecDeque::with_capacity(TREND),
            });
            vm.status.clone_from(&new.status);
            vm.cores = 0.0;
            let mut grants = 0;
            for entry in &new.cores {
                let (old_busy, old_grants) = old
                    .and_then(|old| core_of(old, entry.core))
                    .unwrap_or_default();
                let share = match elapsed {
                    Some(elapsed) => {
                        (entry.busy_ns.saturating_sub(old_busy) as f64 / elapsed).min(1.0)
                    }
                    None => f64::from(u8::from(entry.running)),
                };
                grants += entry.grants.saturating_sub(old_grants);
                vm.cores += share;
                if share > 0.0
                    && let Ok(index) = self.cores.binary_search_by_key(&entry.core, |core| core.id)
                {
                    self.cores[index].shares.push((vm.slot, share));
                }
            }
            vm.grants_per_s = elapsed.map_or(0.0, |elapsed| grants as f64 * 1e9 / elapsed);
            if elapsed.is_some() {
                all_grants += grants;
                push_bounded(&mut vm.trend, vm.cores, TREND);
            }
        }
        for core in &mut self.cores {
            core.shares.sort_unstable_by_key(|&(slot, _)| slot);
        }

        if elapsed.is_some() {
            let mut used: Vec<_> = self.vms.values().map(|vm| (vm.slot, vm.cores)).collect();
            used.sort_unstable_by_key(|&(slot, _)| slot);
            let point = HistoryPoint {
                time_ns: stats.time_ns,
                used,
            };
            push_bounded(&mut self.history, point, HISTORY);
        }
        self.totals.push_back(Totals {
            time_ns: stats.time_ns,
            grants: self.totals.back().map_or(0, |totals| totals.grants) + all_grants,
            transfers: stats.transfers.clone(),
            wakes: stats.wakes.clone(),
        });
        // Keep one sample from before the window, to have all of it.
        while self
            .totals
            .get(1)
            .is_some_and(|second| stats.time_ns - second.time_ns >= WINDOW_NS)
        {
            self.totals.pop_front();
        }
        self.last = Some(stats);
    }

    fn window(&self) -> Option<(&Totals, &Totals, f64)> {
        let (first, last) = (self.totals.front()?, self.totals.back()?);
        let seconds = (last.time_ns - first.time_ns) as f64 / 1e9;
        (seconds > 0.0).then_some((first, last, seconds))
    }

    /// How often any vCPU got a core, per second.
    pub fn grants_per_s(&self) -> f64 {
        self.window().map_or(0.0, |(first, last, seconds)| {
            (last.grants - first.grants) as f64 / seconds
        })
    }

    /// Cores that went from one VM to another. `None` if none did.
    pub fn transfers(&self) -> Option<Switching> {
        let (first, last, seconds) = self.window()?;
        switching(&first.transfers, &last.transfers, seconds)
    }

    /// Free cores that went to a VM. `None` if none did.
    pub fn wakes(&self) -> Option<Switching> {
        let (first, last, seconds) = self.window()?;
        switching(&first.wakes, &last.wakes, seconds)
    }
}

fn push_bounded<T>(queue: &mut VecDeque<T>, value: T, limit: usize) {
    if queue.len() == limit {
        queue.pop_front();
    }
    queue.push_back(value);
}

fn core_of(vm: &VmCoreStats, core: usize) -> Option<(u64, u64)> {
    // Fluxion lists cores in ascending order.
    let index = vm.cores.binary_search_by_key(&core, |entry| entry.core);
    index
        .ok()
        .map(|index| (vm.cores[index].busy_ns, vm.cores[index].grants))
}

fn switching(first: &LatencyStats, last: &LatencyStats, seconds: f64) -> Option<Switching> {
    let mut old = first.buckets.iter().peekable();
    let buckets: Vec<(u64, u64)> = last
        .buckets
        .iter()
        .map(|&(max_ns, count)| {
            let before = old
                .next_if(|&&(old_max, _)| old_max == max_ns)
                .map_or(0, |&(_, count)| count);
            (max_ns, count.saturating_sub(before))
        })
        .collect();
    let count: u64 = buckets.iter().map(|&(_, count)| count).sum();
    if count == 0 {
        return None;
    }
    let percentile = |percent: u64| {
        let rank = (count * percent).div_ceil(100);
        let mut seen = 0;
        buckets
            .iter()
            .find(|&&(_, count)| {
                seen += count;
                seen >= rank
            })
            .map_or(0, |&(max_ns, _)| max_ns)
    };
    Some(Switching {
        per_s: count as f64 / seconds,
        avg_ns: last.sum_ns.saturating_sub(first.sum_ns) / count,
        p50_ns: percentile(50),
        p90_ns: percentile(90),
        p99_ns: percentile(99),
    })
}

/// Hands out the numbers that pick a VM's letter and colour.
#[derive(Default)]
struct Slots {
    used: Vec<bool>,
    /// Free slots, the one that has been free the longest first.
    free: VecDeque<usize>,
}

/// The slots that have a colour of their own.
pub const COLORED_SLOTS: usize = 8;

impl Slots {
    /// Prefers slots with a colour. Among them it takes one that no VM has had,
    /// then the one that has been free the longest, because the history chart
    /// still shows the VMs that had the others.
    fn take(&mut self) -> usize {
        if self.used.len() >= COLORED_SLOTS {
            let colored = self.free.iter().position(|&slot| slot < COLORED_SLOTS);
            let index = colored.or((!self.free.is_empty()).then_some(0));
            if let Some(slot) = index.and_then(|index| self.free.remove(index)) {
                self.used[slot] = true;
                return slot;
            }
        }
        self.used.push(true);
        self.used.len() - 1
    }

    fn free(&mut self, slot: usize) {
        if std::mem::replace(&mut self.used[slot], false) {
            self.free.push_back(slot);
        }
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use hf_ctl::core_stats::CoreEntry;

    pub fn stats(time_ms: u64, cores: usize, vms: Vec<VmCoreStats>) -> CoreStats {
        CoreStats {
            schema_version: 1,
            daemon_uuid: "daemon".to_owned(),
            backend: "affinity".to_owned(),
            control_core: 0,
            dataplane_core: 1,
            vm_cores: (2..2 + cores).collect(),
            time_ns: time_ms * 1_000_000,
            vms,
            transfers: LatencyStats::default(),
            wakes: LatencyStats::default(),
        }
    }

    /// A VM with `(core, busy ms, grants, running)` for each core.
    pub fn vm(id: u64, cores: &[(usize, u64, u64, bool)]) -> VmCoreStats {
        VmCoreStats {
            id,
            uuid: String::new(),
            name: format!("vm-{id}"),
            status: "running".to_owned(),
            priority: "best_effort".to_owned(),
            max_cores: 4,
            guaranteed_cores: 1,
            memory_mb: 64,
            cores: cores
                .iter()
                .map(|&(core, busy_ms, grants, running)| CoreEntry {
                    core,
                    busy_ns: busy_ms * 1_000_000,
                    grants,
                    running,
                })
                .collect(),
        }
    }

    #[test]
    fn the_first_answer_shows_who_runs_now() {
        let mut model = Model::default();
        model.update(stats(
            1000,
            2,
            vec![vm(0, &[(2, 900, 5, true), (3, 100, 1, false)])],
        ));
        assert_eq!(model.cores[0].shares, [(0, 1.0)]);
        assert!(model.cores[1].shares.is_empty());
        assert!(model.history.is_empty());
        assert_eq!(model.grants_per_s(), 0.0);
        assert_eq!(model.transfers(), None);
    }

    #[test]
    fn later_answers_show_what_changed() {
        let mut model = Model::default();
        model.update(stats(1000, 2, vec![vm(0, &[(2, 900, 5, true)])]));
        model.update(stats(
            1500,
            2,
            vec![
                vm(0, &[(2, 1025, 15, false), (3, 250, 5, true)]),
                // Created since: all of it is new.
                vm(1, &[(2, 375, 1, true)]),
            ],
        ));
        assert_eq!(model.cores[0].shares, [(0, 0.25), (1, 0.75)]);
        assert_eq!(model.cores[1].shares, [(0, 0.5)]);
        assert_eq!(model.vms[&0].cores, 0.75);
        assert_eq!(model.vms[&0].grants_per_s, 30.0);
        assert_eq!(model.used(), 1.5);
        assert_eq!(model.grants_per_s(), 32.0);
        assert_eq!(model.history[0].used, [(0, 0.75), (1, 0.75)]);
    }

    #[test]
    fn a_new_daemon_starts_over() {
        let mut model = Model::default();
        model.update(stats(1000, 1, vec![vm(0, &[(2, 900, 5, true)])]));
        model.update(stats(1500, 1, vec![vm(0, &[(2, 900, 5, true)])]));
        let mut other = stats(2000, 1, vec![vm(0, &[(2, 1, 1, true)])]);
        other.daemon_uuid = "another".to_owned();
        model.update(other);
        assert!(model.history.is_empty());
        assert_eq!(model.cores[0].shares, [(0, 1.0)]);
    }

    #[test]
    fn percentiles_cover_only_the_window() {
        let mut model = Model::default();
        let mut sample = |time_ms: u64, sum_ns: u64, buckets: &[(u64, u64)]| {
            let mut stats = stats(time_ms, 1, Vec::new());
            stats.transfers = LatencyStats {
                count: buckets.iter().map(|&(_, count)| count).sum(),
                sum_ns,
                buckets: buckets.to_vec(),
            };
            model.update(stats);
            model.transfers()
        };
        sample(0, 5_000_000, &[(5_000_000, 1)]);
        let first = sample(
            10_000,
            5_009_000,
            &[(10, 50), (100, 40), (1000, 9), (2000, 1), (5_000_000, 1)],
        );
        assert_eq!(
            first,
            Some(Switching {
                per_s: 10.0,
                avg_ns: 90,
                p50_ns: 10,
                p90_ns: 100,
                p99_ns: 1000,
            })
        );
        // Ten seconds later none of these is recent.
        let later = sample(
            20_000,
            5_009_000,
            &[(10, 50), (100, 40), (1000, 9), (2000, 1), (5_000_000, 1)],
        );
        assert_eq!(later, None);
    }

    #[test]
    fn a_vm_keeps_its_slot_and_old_slots_rest_first() {
        let mut slots = Slots::default();
        assert_eq!([slots.take(), slots.take(), slots.take()], [0, 1, 2]);
        slots.free(1);
        slots.free(0);
        // Never used colours come first.
        assert_eq!(slots.take(), 3);
        for expected in 4..COLORED_SLOTS {
            assert_eq!(slots.take(), expected);
        }
        assert_eq!([slots.take(), slots.take()], [1, 0]);
        assert_eq!(slots.take(), COLORED_SLOTS);
        slots.free(COLORED_SLOTS);
        slots.free(5);
        assert_eq!([slots.take(), slots.take()], [5, COLORED_SLOTS]);
    }
}
