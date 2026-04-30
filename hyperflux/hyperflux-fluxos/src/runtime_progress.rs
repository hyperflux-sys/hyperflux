use hyperflux_common::{
    RUNTIME_PROGRESS_ABI_VERSION, RUNTIME_PROGRESS_BASE, RuntimeProgressBlock,
    RuntimeProgressSnapshot,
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
