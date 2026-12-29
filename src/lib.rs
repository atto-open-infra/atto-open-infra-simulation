//! Deterministic seeded event ordering model; no real network or storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    Crash(u32),
    Restart(u32),
    Partition(u32, u32),
    Heal(u32, u32),
}
pub fn schedule(seed: u64, mut events: Vec<Event>) -> Vec<Event> {
    let mut state = seed;
    for i in (1..events.len()).rev() {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        events.swap(i, ((state >> 32) % (i as u64 + 1)) as usize);
    }
    events
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn replay() {
        let events = vec![
            Event::Crash(1),
            Event::Restart(1),
            Event::Partition(1, 2),
            Event::Heal(1, 2),
        ];
        assert_eq!(schedule(42, events.clone()), schedule(42, events));
    }
    #[test]
    fn empty() {
        assert!(schedule(0, vec![]).is_empty());
    }
}

pub mod network;
