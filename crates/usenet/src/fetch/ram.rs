//! Whole articles kept in memory, least recently used going first when the memory
//! budget is short. One a reader still holds is never dropped.

use crate::article::Article;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

#[derive(Default)]
pub struct Ram {
    articles: HashMap<String, (Arc<Article>, u64)>,
    /// Use stamp to message-id, oldest first.
    by_use: BTreeMap<u64, String>,
    stamp: u64,
}

impl Ram {
    pub fn get(&mut self, id: &str) -> Option<Arc<Article>> {
        let (article, used) = self.articles.get_mut(id)?;
        self.by_use.remove(used);
        self.stamp += 1;
        *used = self.stamp;
        self.by_use.insert(self.stamp, id.to_string());
        Some(article.clone())
    }

    pub fn insert(&mut self, id: &str, article: Arc<Article>) {
        self.stamp += 1;
        if let Some((_, used)) = self.articles.insert(id.to_string(), (article, self.stamp)) {
            self.by_use.remove(&used);
        }
        self.by_use.insert(self.stamp, id.to_string());
    }

    /// Drops the least recently used article no one else holds; false when there is none.
    pub fn evict_one(&mut self) -> bool {
        let victim = self
            .by_use
            .iter()
            .find(|(_, id)| Arc::strong_count(&self.articles[id.as_str()].0) == 1)
            .map(|(&used, id)| (used, id.clone()));
        let Some((used, id)) = victim else {
            return false;
        };
        self.by_use.remove(&used);
        self.articles.remove(&id);
        true
    }

    /// Drops every article no one else holds.
    pub fn clear(&mut self) {
        while self.evict_one() {}
    }

    /// Keeps the most recently used articles no one else holds, up to `limit` bytes.
    pub fn fit(&mut self, limit: u64) {
        let mut kept = 0;
        let mut over = Vec::new();
        for (&used, id) in self.by_use.iter().rev() {
            let article = &self.articles[id.as_str()].0;
            if Arc::strong_count(article) > 1 {
                continue;
            }
            kept += article.data.capacity() as u64;
            if kept > limit {
                over.push((used, id.clone()));
            }
        }
        for (used, id) in over {
            self.by_use.remove(&used);
            self.articles.remove(&id);
        }
    }
}
