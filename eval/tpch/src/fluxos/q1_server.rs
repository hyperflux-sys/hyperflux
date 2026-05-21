//! FluxOS host-driven TPC-H Q1 server.

use alloc::boxed::Box;
use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, Ordering};

use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::serial_println;
use tpch_common::recv_exact;
use tpch_q1::{Dataset, execute_q1_for_request, load_dataset};
use tpch_q1_common::{
    Q1_PORT, Q1_REPLY_LEN, Q1_REQUEST_LEN, SHUTDOWN_SENTINEL, build_q1_reply, parse_q1_request,
};

const LISTEN_BACKLOG: u32 = 32;

fn handle_stream(stream: TcpStream, ds: Arc<Dataset>, shutdown: Arc<AtomicBool>) {
    loop {
        let mut req_buf = [0u8; Q1_REQUEST_LEN];
        if !recv_exact(&stream, &mut req_buf) {
            return;
        }
        let req = parse_q1_request(&req_buf);
        if req.query_id == SHUTDOWN_SENTINEL {
            serial_println!("tpch_q1: shutdown sentinel");
            shutdown.store(true, Ordering::Release);
            return;
        }

        let exec_start_tsc = read_tsc_serialized();
        let groups = execute_q1_for_request(&ds, req.query_id);
        let exec_end_tsc = read_tsc_serialized();
        let reply_tsc = read_tsc_serialized();

        let mut reply_buf = [0u8; Q1_REPLY_LEN];
        build_q1_reply(
            &mut reply_buf,
            req.query_id,
            req.submit_tsc,
            exec_start_tsc,
            exec_end_tsc,
            reply_tsc,
            &groups,
        );
        if let Err(e) = stream.send(&reply_buf) {
            serial_println!("tpch_q1: send reply failed: {:?}", e);
            return;
        }
    }
}

fn accept_loop(ds: &Arc<Dataset>) {
    let listener = match TcpListener::bind(Q1_PORT, LISTEN_BACKLOG) {
        Ok(l) => l,
        Err(e) => {
            serial_println!("tpch_q1: bind({}) failed: {:?}", Q1_PORT, e);
            return;
        }
    };
    serial_println!("tpch_q1: listening on port {}", Q1_PORT);

    let shutdown = Arc::new(AtomicBool::new(false));
    while !shutdown.load(Ordering::Acquire) {
        let stream = match listener.try_accept() {
            Ok(Some(s)) => s,
            Ok(None) => {
                hyperflux_fluxos::yield_now();
                continue;
            }
            Err(e) => {
                serial_println!("tpch_q1: accept failed: {:?}", e);
                break;
            }
        };
        let ds_conn = Arc::clone(ds);
        let shutdown_conn = Arc::clone(&shutdown);
        if hyperflux_fluxos::spawn_closure(Box::new(move || {
            handle_stream(stream, ds_conn, shutdown_conn)
        }))
        .is_err()
        {
            serial_println!("tpch_q1: connection spawn failed");
        }
    }
}

pub fn main() {
    serial_println!("tpch_q1: booting, loading lineitem columns from attached_dir 'data'");
    let ds = Arc::new(load_dataset());
    accept_loop(&ds);
    serial_println!("tpch_q1: exiting");
}
