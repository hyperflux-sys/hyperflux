use hyperflux_common::{
    RUNTIME_PROGRESS_ABI_VERSION, RUNTIME_PROGRESS_BASE, RUNTIME_PROGRESS_LANE_ABI_VERSION,
    RUNTIME_PROGRESS_LANE_BASE, RuntimeProgressBlock, RuntimeProgressLaneBlock,
    RuntimeProgressLaneSnapshot, RuntimeProgressSnapshot,
};

fn block() -> &'static RuntimeProgressBlock {
    unsafe { &*(RUNTIME_PROGRESS_BASE as *const RuntimeProgressBlock) }
}

pub(crate) fn snapshot() -> Option<RuntimeProgressSnapshot> {
    let block = block();
    if block.abi_version != RUNTIME_PROGRESS_ABI_VERSION {
        return None;
    }
    Some(block.stable_snapshot())
}

fn lane_block() -> &'static RuntimeProgressLaneBlock {
    unsafe { &*(RUNTIME_PROGRESS_LANE_BASE as *const RuntimeProgressLaneBlock) }
}

pub(crate) fn lane_snapshot(vcpu_id: usize) -> Option<RuntimeProgressLaneSnapshot> {
    let block = lane_block();
    if block.abi_version != RUNTIME_PROGRESS_LANE_ABI_VERSION {
        return None;
    }
    block.stable_lane_snapshot(vcpu_id)
}
