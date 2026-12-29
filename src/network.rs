//! Deterministic network model: queued frames are volatile and tagged with
//! both endpoint incarnations. No hidden wall clock or random source.
use std::collections::{BTreeMap, BTreeSet, VecDeque};
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    Partition(u32, u32),
    Heal(u32, u32),
    Crash(u32),
    Restart(u32),
    Send { from: u32, to: u32, body: Vec<u8> },
    Deliver,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Changed,
    Queued(u64),
    Dropped,
    Delivered {
        seq: u64,
        from: u32,
        to: u32,
        body: Vec<u8>,
    },
    Empty,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    UnknownNode,
    InvalidLink,
    AlreadyDown,
    AlreadyUp,
    Full,
    TooLarge,
    Exhausted,
    InvalidConfig,
}
#[derive(Clone)]
struct Node {
    alive: bool,
    incarnation: u64,
}
struct Frame {
    seq: u64,
    from: u32,
    to: u32,
    source_epoch: u64,
    destination_epoch: u64,
    body: Vec<u8>,
}
pub struct Network {
    nodes: BTreeMap<u32, Node>,
    blocked: BTreeSet<(u32, u32)>,
    queue: VecDeque<Frame>,
    sequence: u64,
    capacity: usize,
    max_frame: usize,
}
impl Network {
    pub fn new(ids: &[u32], capacity: usize, max_frame: usize) -> Result<Self, Error> {
        if ids.is_empty() || capacity == 0 || max_frame == 0 {
            return Err(Error::InvalidConfig);
        }
        let nodes: BTreeMap<_, _> = ids
            .iter()
            .map(|id| {
                (
                    *id,
                    Node {
                        alive: true,
                        incarnation: 1,
                    },
                )
            })
            .collect();
        if nodes.len() != ids.len() {
            return Err(Error::InvalidConfig);
        }
        Ok(Self {
            nodes,
            blocked: BTreeSet::new(),
            queue: VecDeque::new(),
            sequence: 0,
            capacity,
            max_frame,
        })
    }
    fn node(&self, id: u32) -> Result<&Node, Error> {
        self.nodes.get(&id).ok_or(Error::UnknownNode)
    }
    fn pair(&self, a: u32, b: u32) -> Result<(u32, u32), Error> {
        self.node(a)?;
        self.node(b)?;
        if a == b {
            return Err(Error::InvalidLink);
        }
        Ok((a.min(b), a.max(b)))
    }
    pub fn step(&mut self, step: Step) -> Result<Outcome, Error> {
        match step {
            Step::Partition(a, b) => {
                let p = self.pair(a, b)?;
                self.blocked.insert(p);
                Ok(Outcome::Changed)
            }
            Step::Heal(a, b) => {
                let p = self.pair(a, b)?;
                self.blocked.remove(&p);
                Ok(Outcome::Changed)
            }
            Step::Crash(id) => {
                let n = self.nodes.get_mut(&id).ok_or(Error::UnknownNode)?;
                if !n.alive {
                    return Err(Error::AlreadyDown);
                }
                n.alive = false;
                Ok(Outcome::Changed)
            }
            Step::Restart(id) => {
                let n = self.nodes.get_mut(&id).ok_or(Error::UnknownNode)?;
                if n.alive {
                    return Err(Error::AlreadyUp);
                }
                n.incarnation = n.incarnation.checked_add(1).ok_or(Error::Exhausted)?;
                n.alive = true;
                Ok(Outcome::Changed)
            }
            Step::Send { from, to, body } => {
                let pair = self.pair(from, to)?;
                let a = self.node(from)?;
                let b = self.node(to)?;
                if body.len() > self.max_frame {
                    return Err(Error::TooLarge);
                }
                if !a.alive || !b.alive || self.blocked.contains(&pair) {
                    return Ok(Outcome::Dropped);
                }
                if self.queue.len() >= self.capacity {
                    return Err(Error::Full);
                }
                let source_epoch = a.incarnation;
                let destination_epoch = b.incarnation;
                let seq = self.sequence.checked_add(1).ok_or(Error::Exhausted)?;
                self.sequence = seq;
                self.queue.push_back(Frame {
                    seq,
                    from,
                    to,
                    source_epoch,
                    destination_epoch,
                    body,
                });
                Ok(Outcome::Queued(seq))
            }
            Step::Deliver => {
                let Some(f) = self.queue.pop_front() else {
                    return Ok(Outcome::Empty);
                };
                let a = self.node(f.from)?;
                let b = self.node(f.to)?;
                if !a.alive
                    || !b.alive
                    || a.incarnation != f.source_epoch
                    || b.incarnation != f.destination_epoch
                    || self.blocked.contains(&self.pair(f.from, f.to)?)
                {
                    return Ok(Outcome::Dropped);
                }
                Ok(Outcome::Delivered {
                    seq: f.seq,
                    from: f.from,
                    to: f.to,
                    body: f.body,
                })
            }
        }
    }
    pub fn replay(&mut self, steps: impl IntoIterator<Item = Step>) -> Vec<Result<Outcome, Error>> {
        steps.into_iter().map(|s| self.step(s)).collect()
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn send() -> Step {
        Step::Send {
            from: 1,
            to: 2,
            body: vec![1],
        }
    }
    #[test]
    fn reproducible_partition_and_incarnation() {
        let steps = vec![
            send(),
            Step::Partition(2, 1),
            Step::Deliver,
            send(),
            Step::Heal(1, 2),
            send(),
            Step::Crash(2),
            Step::Restart(2),
            Step::Deliver,
            send(),
            Step::Deliver,
        ];
        let mut a = Network::new(&[1, 2, 3], 2, 4).unwrap();
        let mut b = Network::new(&[1, 2, 3], 2, 4).unwrap();
        let trace = a.replay(steps.clone());
        assert_eq!(trace, b.replay(steps));
        assert_eq!(trace[2], Ok(Outcome::Dropped));
        assert_eq!(trace[3], Ok(Outcome::Dropped));
        assert_eq!(trace[8], Ok(Outcome::Dropped));
        assert_eq!(
            trace[10],
            Ok(Outcome::Delivered {
                seq: 3,
                from: 1,
                to: 2,
                body: vec![1]
            })
        );
    }
    #[test]
    fn bounded_queue_and_input() {
        let mut n = Network::new(&[1, 2], 1, 1).unwrap();
        assert_eq!(n.step(send()), Ok(Outcome::Queued(1)));
        assert_eq!(n.step(send()), Err(Error::Full));
        assert_eq!(
            n.step(Step::Send {
                from: 1,
                to: 2,
                body: vec![1, 2]
            }),
            Err(Error::TooLarge)
        );
        assert_eq!(n.step(Step::Partition(1, 3)), Err(Error::UnknownNode));
        assert_eq!(
            n.step(Step::Deliver),
            Ok(Outcome::Delivered {
                seq: 1,
                from: 1,
                to: 2,
                body: vec![1]
            })
        );
    }
}
