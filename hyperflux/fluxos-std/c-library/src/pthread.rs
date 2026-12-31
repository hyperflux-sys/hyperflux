//! The locks and thread-local values of POSIX threads. C code cannot start threads.
//!
//! Each C object is one pointer, null at first, because C may initialize it with zeros
//! at compile time. The first use allocates what it stands for.

use std::cell::RefCell;
use std::ffi::{c_int, c_uint, c_void};
use std::ptr;
use std::sync::atomic::{AtomicPtr, Ordering};
use std::sync::{Condvar, Mutex, Once};

use crate::{EBUSY, EINVAL};

#[repr(transparent)]
struct Object<T>(AtomicPtr<T>);

impl<T: Default> Object<T> {
    fn get(&self) -> &T {
        let mut current = self.0.load(Ordering::Acquire);
        if current.is_null() {
            let new = Box::into_raw(Box::<T>::default());
            current = match self.0.compare_exchange(
                ptr::null_mut(),
                new,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => new,
                Err(other) => {
                    // SAFETY: no other thread has seen it.
                    drop(unsafe { Box::from_raw(new) });
                    other
                }
            };
        }
        // SAFETY: it stays until `destroy`, after which C must not use the object.
        unsafe { &*current }
    }

    fn destroy(&self) {
        let current = self.0.swap(ptr::null_mut(), Ordering::AcqRel);
        if !current.is_null() {
            // SAFETY: `get` made it with `Box`, and C no longer uses the object.
            drop(unsafe { Box::from_raw(current) });
        }
    }
}

/// A lock without guards: C locks and unlocks in separate calls. As in the usual C
/// libraries, readers do not wait for writers that wait, so that a thread can take a
/// read lock twice.
#[derive(Default)]
struct Lock {
    holders: Mutex<Holders>,
    released: Condvar,
}

#[derive(Default, PartialEq)]
enum Holders {
    #[default]
    None,
    Readers(usize),
    Writer,
}

impl Lock {
    /// Changes the holders as soon as `change` can, which returns `None` until then.
    fn wait(&self, change: impl Fn(&Holders) -> Option<Holders>) {
        let mut holders = self.holders.lock().unwrap();
        loop {
            if let Some(new) = change(&holders) {
                *holders = new;
                return;
            }
            holders = self.released.wait(holders).unwrap();
        }
    }

    fn try_change(&self, change: impl Fn(&Holders) -> Option<Holders>) -> c_int {
        let mut holders = self.holders.lock().unwrap();
        match change(&holders) {
            Some(new) => {
                *holders = new;
                0
            }
            None => EBUSY,
        }
    }

    fn release(&self) {
        let mut holders = self.holders.lock().unwrap();
        *holders = match *holders {
            Holders::None => panic!("C code released a lock that nobody holds"),
            Holders::Readers(count) if count > 1 => Holders::Readers(count - 1),
            Holders::Readers(_) | Holders::Writer => Holders::None,
        };
        if *holders == Holders::None {
            drop(holders);
            self.released.notify_all();
        }
    }
}

fn read(holders: &Holders) -> Option<Holders> {
    match holders {
        Holders::None => Some(Holders::Readers(1)),
        Holders::Readers(count) => Some(Holders::Readers(count + 1)),
        Holders::Writer => None,
    }
}

fn write(holders: &Holders) -> Option<Holders> {
    (*holders == Holders::None).then_some(Holders::Writer)
}

/// Functions that take an object which C has initialized and not destroyed.
macro_rules! object_functions {
    ($($function:ident($object:ident: $type:ty) $body:block)*) => {$(
        /// # Safety
        /// The pointer must be to an object that is initialized and not destroyed.
        #[unsafe(no_mangle)]
        unsafe extern "C" fn $function($object: *const Object<$type>) -> c_int {
            // SAFETY: the caller promises it.
            let $object = unsafe { &*$object };
            $body
        }
    )*};
}

object_functions! {
    pthread_mutex_destroy(lock: Lock) { lock.destroy(); 0 }
    pthread_mutex_lock(lock: Lock) { lock.get().wait(write); 0 }
    pthread_mutex_trylock(lock: Lock) { lock.get().try_change(write) }
    pthread_mutex_unlock(lock: Lock) { lock.get().release(); 0 }

    pthread_rwlock_destroy(lock: Lock) { lock.destroy(); 0 }
    pthread_rwlock_rdlock(lock: Lock) { lock.get().wait(read); 0 }
    pthread_rwlock_tryrdlock(lock: Lock) { lock.get().try_change(read) }
    pthread_rwlock_wrlock(lock: Lock) { lock.get().wait(write); 0 }
    pthread_rwlock_trywrlock(lock: Lock) { lock.get().try_change(write) }
    pthread_rwlock_unlock(lock: Lock) { lock.get().release(); 0 }
}

/// Nothing implements attributes, so `include/pthread.h` has no way to make them.
///
/// # Safety
/// `lock` must have room for the object.
#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_mutex_init(lock: *mut Object<Lock>, _: *const c_void) -> c_int {
    // SAFETY: the caller promises it.
    unsafe { lock.write(Object(AtomicPtr::default())) };
    0
}

/// # Safety
/// `lock` must have room for the object.
#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_rwlock_init(
    lock: *mut Object<Lock>,
    attributes: *const c_void,
) -> c_int {
    // SAFETY: the caller promises it.
    unsafe { pthread_mutex_init(lock, attributes) }
}

struct OnceFlag(Once);

impl Default for OnceFlag {
    fn default() -> Self {
        Self(Once::new())
    }
}

/// # Safety
/// `once` must be initialized.
#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_once(
    once: *const Object<OnceFlag>,
    function: extern "C" fn(),
) -> c_int {
    // SAFETY: the caller promises it.
    unsafe { &*once }.get().0.call_once(|| function());
    0
}

type Destructor = extern "C" fn(*mut c_void);

/// For each key that was created, its destructor. Keys are not used again.
static DESTRUCTORS: Mutex<Vec<Option<Destructor>>> = Mutex::new(Vec::new());

/// The values of one thread. A key that is not in it has the value null.
struct Values(RefCell<Vec<*mut c_void>>);

impl Drop for Values {
    /// The destructors find all values gone, and cannot set new ones.
    fn drop(&mut self) {
        for (key, value) in self.0.take().into_iter().enumerate() {
            let destructor = DESTRUCTORS.lock().unwrap()[key];
            if let Some(destructor) = destructor
                && !value.is_null()
            {
                destructor(value);
            }
        }
    }
}

thread_local!(static VALUES: Values = const { Values(RefCell::new(Vec::new())) });

/// # Safety
/// `key` must be writable.
#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_key_create(key: *mut c_uint, destructor: Option<Destructor>) -> c_int {
    let mut destructors = DESTRUCTORS.lock().unwrap();
    // SAFETY: the caller promises it.
    unsafe { key.write(destructors.len() as c_uint) };
    destructors.push(destructor);
    0
}

/// As POSIX has it, the destructor no longer runs, whatever values are left.
#[unsafe(no_mangle)]
extern "C" fn pthread_key_delete(key: c_uint) -> c_int {
    let mut destructors = DESTRUCTORS.lock().unwrap();
    match destructors.get_mut(key as usize) {
        Some(destructor) => {
            *destructor = None;
            0
        }
        None => EINVAL,
    }
}

#[unsafe(no_mangle)]
extern "C" fn pthread_getspecific(key: c_uint) -> *mut c_void {
    VALUES
        .try_with(|values| values.0.borrow().get(key as usize).copied())
        .ok()
        .flatten()
        .unwrap_or(ptr::null_mut())
}

#[unsafe(no_mangle)]
extern "C" fn pthread_setspecific(key: c_uint, value: *mut c_void) -> c_int {
    let key = key as usize;
    if key >= DESTRUCTORS.lock().unwrap().len() {
        return EINVAL;
    }
    let set = VALUES.try_with(|values| {
        let mut values = values.0.borrow_mut();
        if values.len() <= key {
            values.resize(key + 1, ptr::null_mut());
        }
        values[key] = value;
    });
    if set.is_ok() { 0 } else { EINVAL }
}
