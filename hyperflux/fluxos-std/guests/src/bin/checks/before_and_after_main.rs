//! Functions that run before `main`, and after it.

use std::ffi::{c_char, c_int};
use std::sync::Mutex;
use std::thread;

/// The priorities of the functions that ran, in this order.
static RAN: Mutex<Vec<c_int>> = Mutex::new(Vec::new());

/// The functions of `code.c` call it too.
#[unsafe(no_mangle)]
extern "C" fn ran_before_main(priority: c_int) {
    RAN.lock().unwrap().push(priority);
}

/// The section has the priority in its name.
#[used]
#[unsafe(link_section = ".init_array.00300")]
static USE_STD: extern "C" fn(c_int, *const *const c_char, *const *const c_char) = use_std;

extern "C" fn use_std(count: c_int, arguments: *const *const c_char, env: *const *const c_char) {
    assert_eq!(count, 0);
    // SAFETY: a null pointer ends both lists.
    assert!(unsafe { (*arguments).is_null() && (*env).is_null() });
    assert_eq!(std::env::var("GREETING").as_deref(), Ok("hello world"));
    thread::spawn(|| ran_before_main(300)).join().unwrap();
}

pub fn check_before() {
    // The last one has no priority.
    assert_eq!(*RAN.lock().unwrap(), [101, 200, 300, 0]);
}

/// Of the functions in `code.c` that run at the end. The host checks the lines.
#[unsafe(no_mangle)]
extern "C" fn ran_after_main(priority: c_int) {
    println!("after main: {priority}");
}
