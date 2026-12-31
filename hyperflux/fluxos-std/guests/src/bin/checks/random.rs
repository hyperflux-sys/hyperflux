//! Packages that ask the system for random numbers. Nothing in this program tells
//! them how.

use std::collections::HashSet;
use std::thread;

type Fill = fn(&mut [u8]);

const FILLS: [Fill; 3] = [
    |bytes| getrandom_02::getrandom(bytes).unwrap(),
    |bytes| getrandom_03::fill(bytes).unwrap(),
    |bytes| getrandom_04::fill(bytes).unwrap(),
];

/// Every byte that was asked for is written, and none after it.
pub fn bytes() {
    const AFTER: usize = 8;
    for fill in FILLS {
        for len in (0..=33).chain([255, 4096, 4099]) {
            // A byte that is not written stays 0 every time. One that is written is 0
            // in all rounds with a probability of 1 in 2^128.
            let mut seen = vec![0; len];
            for _ in 0..16 {
                let mut bytes = vec![0; len + AFTER];
                fill(&mut bytes[..len]);
                let (inside, after) = bytes.split_at(len);
                assert_eq!(after, [0; AFTER], "wrote more than {len} bytes");
                seen.iter_mut().zip(inside).for_each(|(s, b)| *s |= b);
            }
            assert!(!seen.contains(&0), "did not write all of {len} bytes");
        }

        let threads: Vec<_> = (0..8)
            .map(|_| {
                thread::spawn(move || {
                    let mut bytes = [0; 4099];
                    fill(&mut bytes);
                    bytes
                })
            })
            .collect();
        // No 16 bytes are the same as others, in one thread or in two.
        let parts: HashSet<[u8; 16]> = threads
            .into_iter()
            .flat_map(|thread| thread.join().unwrap().as_chunks().0.to_vec())
            .collect();
        assert_eq!(parts.len(), 8 * (4099 / 16));
    }
    assert_ne!(getrandom_03::u64(), getrandom_03::u64());
    assert_ne!(getrandom_04::u64(), getrandom_04::u64());
}

pub fn packages() {
    // Each thread has its own generator, which starts from the system's numbers.
    let numbers: HashSet<u128> = (0..8)
        .map(|_| thread::spawn(rand::random::<u128>))
        .map(|thread| thread.join().unwrap())
        .collect();
    assert_eq!(numbers.len(), 8);

    let ids: HashSet<uuid::Uuid> = (0..1000).map(|_| uuid::Uuid::new_v4()).collect();
    assert_eq!(ids.len(), 1000);
    assert!(ids.iter().all(|id| id.get_version_num() == 4));
}
