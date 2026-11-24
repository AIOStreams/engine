//! Articles no provider will give, remembered for a minute so readers and the census
//! don't ask every provider again for each.

use super::FetchError;
use crate::Time;
use std::collections::{HashMap, VecDeque};
use std::time::Duration;

const TTL: Duration = Duration::from_secs(60);
const CAPACITY: usize = 16_384;

#[derive(Default)]
pub struct Misses {
    by_id: HashMap<String, (Time, FetchError)>,
    /// Oldest first.
    order: VecDeque<String>,
}

impl Misses {
    /// Records a definitive verdict.
    pub fn record(&mut self, id: &str, error: &FetchError, now: Time) {
        if !error.is_definitive() {
            return;
        }
        if self.by_id.insert(id.to_string(), (now + TTL, error.clone())).is_none() {
            self.order.push_back(id.to_string());
        }
        while self.order.len() > CAPACITY {
            if let Some(oldest) = self.order.pop_front() {
                self.by_id.remove(&oldest);
            }
        }
    }

    pub fn get(&mut self, id: &str, now: Time) -> Option<FetchError> {
        match self.by_id.get(id) {
            Some((until, error)) if *until > now => Some(error.clone()),
            Some(_) => {
                self.by_id.remove(id);
                None
            }
            None => None,
        }
    }
}
