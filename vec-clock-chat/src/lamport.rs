/// Lamport logical clock. A single monotonically-increasing counter.
///
/// Rules:
///   tick()   — increment before sending; returns the new value to attach to the message.
///   update() — on delivery, set local = max(local, received) + 1.
///
/// Unlike a vector clock, a Lamport timestamp supports a total order (A happened-before B
/// iff lamport_A < lamport_B) but cannot distinguish causally-related events from
/// concurrent ones: if lamport_A == lamport_B you cannot tell whether A and B are
/// concurrent or whether one caused the other.
#[derive(Debug, Clone)]
pub struct LamportClock {
    counter: u64,
}

impl LamportClock {
    pub fn new() -> Self {
        LamportClock { counter: 0 }
    }

    pub fn tick(&mut self) -> u64 {
        self.counter += 1;
        self.counter
    }

    pub fn update(&mut self, received: u64) {
        self.counter = self.counter.max(received) + 1;
    }

    pub fn value(&self) -> u64 {
        self.counter
    }
}
