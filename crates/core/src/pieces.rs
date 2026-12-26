//! Which part of a file each connection downloads.
//!
//! Normally every connection takes the largest part left. When somebody is watching the file, the
//! parts right after the point being played come first.
use crate::db::Database;
use crate::models::ChunkState;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tokio::sync::Mutex;
use uuid::Uuid;

/// Steal half of a part if at least this much remains.
const MIN_STEAL_BYTES: u64 = 512 * 1024;
/// While watching: size of each part, and how far ahead of the player one is still useful.
const WATCH_PIECE_BYTES: u64 = 2 * 1024 * 1024;
const WATCH_AHEAD_BYTES: u64 = 64 * 1024 * 1024;
const NOBODY: u64 = u64::MAX;

pub struct Piece {
    pub index: u32,
    pub start: u64,
    pub current: AtomicU64,
    /// Last byte, included.
    pub end: AtomicU64,
    pub done: AtomicBool,
    /// A connection is working on it.
    busy: AtomicBool,
}

impl Piece {
    fn new(index: u32, start: u64, current: u64, end: u64, done: bool) -> Arc<Self> {
        Arc::new(Self {
            index,
            start,
            current: AtomicU64::new(current),
            end: AtomicU64::new(end),
            done: AtomicBool::new(done),
            busy: AtomicBool::new(false),
        })
    }

    pub fn position(&self) -> u64 {
        self.current.load(Ordering::SeqCst)
    }

    pub fn last(&self) -> u64 {
        self.end.load(Ordering::SeqCst)
    }

    pub fn is_done(&self) -> bool {
        self.done.load(Ordering::SeqCst)
    }

    pub fn to_state(&self) -> ChunkState {
        ChunkState {
            chunk_index: self.index,
            start_byte: self.start,
            current_byte: self.position(),
            end_byte: self.last(),
            done: self.is_done(),
        }
    }
}

/// Where the player is.
pub struct Playhead {
    position: AtomicU64,
    /// Grows at every jump: the connections working elsewhere have to choose again.
    jumps: AtomicU64,
}

impl Default for Playhead {
    fn default() -> Self {
        Self {
            position: AtomicU64::new(NOBODY),
            jumps: AtomicU64::new(0),
        }
    }
}

impl Playhead {
    pub fn follow(&self, position: u64) {
        if self.position.swap(position, Ordering::SeqCst) == NOBODY {
            self.jumps.fetch_add(1, Ordering::SeqCst);
        }
    }

    pub fn jump(&self, position: u64) {
        self.follow(position);
        self.jumps.fetch_add(1, Ordering::SeqCst);
    }

    pub fn stop(&self) {
        self.position.store(NOBODY, Ordering::SeqCst);
    }

    fn get(&self) -> Option<u64> {
        Some(self.position.load(Ordering::SeqCst)).filter(|p| *p != NOBODY)
    }

    pub fn jumps(&self) -> u64 {
        self.jumps.load(Ordering::SeqCst)
    }

    /// True if a connection at `position` should leave its part after a jump.
    pub fn is_far_from(&self, position: u64) -> bool {
        self.get()
            .is_some_and(|p| position < p || position - p > WATCH_AHEAD_BYTES)
    }
}

/// All the parts of a file, in no particular order.
pub struct Pieces {
    id: Uuid,
    db: Arc<Database>,
    list: Mutex<Vec<Arc<Piece>>>,
    /// Off if the progress is saved by somebody else, only once the disk has really written it.
    autosave: bool,
}

impl Pieces {
    pub fn new(id: Uuid, db: Arc<Database>, chunks: Vec<ChunkState>, autosave: bool) -> Self {
        let list = chunks
            .into_iter()
            .map(|c| {
                Piece::new(
                    c.chunk_index,
                    c.start_byte,
                    c.current_byte,
                    c.end_byte,
                    c.done || c.current_byte > c.end_byte,
                )
            })
            .collect();
        Self {
            id,
            db,
            list: Mutex::new(list),
            autosave,
        }
    }

    pub async fn states(&self) -> Vec<ChunkState> {
        self.list
            .lock()
            .await
            .iter()
            .map(|p| p.to_state())
            .collect()
    }

    pub async fn save(&self) {
        let _ = self.db.save_chunks(self.id, &self.states().await);
    }

    /// Saves the progress after making sure that the disk has it: nothing is lost if the disk is
    /// pulled out or closed by force.
    pub async fn save_synced(&self, file: &Arc<std::fs::File>) {
        let states = self.states().await;
        let file = Arc::clone(file);
        if let Ok(Ok(())) = tokio::task::spawn_blocking(move || file.sync_all()).await {
            let _ = self.db.save_chunks(self.id, &states);
        }
    }

    /// First byte after `offset` that is still missing (`offset` itself if it is missing).
    pub async fn available_until(&self, offset: u64) -> u64 {
        let list = self.list.lock().await;
        let mut at = offset;
        while let Some(p) = list.iter().find(|p| p.start <= at && at < p.position()) {
            at = p.position();
        }
        at
    }

    /// True if a connection is about to reach `offset`.
    pub async fn is_coming(&self, offset: u64) -> bool {
        self.list.lock().await.iter().any(|p| {
            p.busy.load(Ordering::SeqCst)
                && p.position() <= offset
                && offset <= p.last()
                && offset - p.position() < WATCH_PIECE_BYTES
        })
    }

    /// The part a free connection should download, reserved until `release`.
    pub async fn take(&self, playhead: &Playhead) -> Option<Arc<Piece>> {
        let mut list = self.list.lock().await;
        let watching = playhead.get();
        let count = list.len();
        if watching.is_some() {
            merge_done(&mut list);
        }
        let mut next_index = list.iter().map(|p| p.index).max().map_or(0, |i| i + 1);
        let mut split = |list: &mut Vec<Arc<Piece>>, piece: &Arc<Piece>, at: u64| {
            let end = piece.end.swap(at - 1, Ordering::SeqCst);
            let rest = Piece::new(next_index, at, at, end, false);
            next_index += 1;
            list.push(Arc::clone(&rest));
            rest
        };

        let free = |p: &&Arc<Piece>| !p.is_done() && !p.busy.load(Ordering::SeqCst);
        if let Some(at) = watching
            && let Some(p) = list
                .iter()
                .filter(free)
                .find(|p| p.position() < at && at <= p.last())
                .cloned()
        {
            split(&mut list, &p, at);
        }
        let from = watching.unwrap_or(0);
        let mut chosen = list
            .iter()
            .filter(free)
            .min_by_key(|p| (p.position() < from, p.position()))
            .cloned();
        if let Some(p) = &chosen
            && watching.is_some()
            && p.last() - p.position() >= WATCH_PIECE_BYTES
        {
            split(&mut list, p, p.position() + WATCH_PIECE_BYTES);
        }
        if chosen.is_none() {
            // Everything is taken: help the connection with the most work left
            let left = |p: &Arc<Piece>| p.last().saturating_sub(p.position());
            chosen = list
                .iter()
                .filter(|p| !p.is_done() && left(p) >= MIN_STEAL_BYTES)
                .max_by_key(|p| left(p))
                .cloned()
                .map(|p| {
                    let middle = p.position() + left(&p) / 2 + 1;
                    split(&mut list, &p, middle)
                });
        }
        if let Some(p) = &chosen {
            p.busy.store(true, Ordering::SeqCst);
        }
        if self.autosave && list.len() != count {
            let states: Vec<ChunkState> = list.iter().map(|p| p.to_state()).collect();
            let _ = self.db.save_chunks(self.id, &states);
        }
        chosen
    }

    pub fn release(&self, piece: &Piece) {
        piece.busy.store(false, Ordering::SeqCst);
    }
}

/// Small parts would pile up while watching: joins the finished ones that touch each other.
fn merge_done(list: &mut Vec<Arc<Piece>>) {
    list.sort_by_key(|p| p.start);
    let mut merged: Vec<Arc<Piece>> = Vec::with_capacity(list.len());
    for p in list.drain(..) {
        match merged.last() {
            Some(last) if last.is_done() && p.is_done() && last.last() + 1 == p.start => {
                let joined = Piece::new(last.index, last.start, p.last() + 1, p.last(), true);
                merged.pop();
                merged.push(joined);
            }
            _ => merged.push(p),
        }
    }
    *list = merged;
}

#[cfg(test)]
mod tests {
    use super::*;

    const MB: u64 = 1024 * 1024;

    fn chunk(i: u32, start: u64, current: u64, end: u64) -> ChunkState {
        ChunkState {
            chunk_index: i,
            start_byte: start,
            current_byte: current,
            end_byte: end,
            done: current > end,
        }
    }

    fn pieces(name: &str, chunks: Vec<ChunkState>) -> (std::path::PathBuf, Pieces) {
        let path = std::env::temp_dir().join(format!("catchyall-{name}-{}.db", Uuid::new_v4()));
        let db = Arc::new(Database::open(&path).unwrap());
        (path, Pieces::new(Uuid::new_v4(), db, chunks, true))
    }

    /// The parts always cover the whole file, without overlapping.
    async fn assert_covers(p: &Pieces, size: u64) {
        let mut states = p.states().await;
        states.sort_by_key(|c| c.start_byte);
        let mut at = 0;
        for c in states {
            assert_eq!(c.start_byte, at);
            at = c.end_byte + 1;
        }
        assert_eq!(at, size);
    }

    #[tokio::test]
    async fn normal_downloads_take_and_then_steal() {
        let size = 100 * MB;
        let (path, p) = pieces(
            "steal",
            vec![
                chunk(0, 0, 0, 50 * MB - 1),
                chunk(1, 50 * MB, 60 * MB, size - 1),
            ],
        );
        let nobody = Playhead::default();
        let a = p.take(&nobody).await.unwrap();
        let b = p.take(&nobody).await.unwrap();
        assert_eq!((a.position(), b.position()), (0, 60 * MB));
        // Third connection: half of what the slowest one has left
        let c = p.take(&nobody).await.unwrap();
        assert_eq!((a.last() + 1, c.last()), (c.position(), 50 * MB - 1));
        assert_covers(&p, size).await;
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn the_player_comes_first() {
        let size = 400 * MB;
        let (path, p) = pieces("watch", vec![chunk(0, 0, 0, size - 1)]);
        let player = Playhead::default();
        player.jump(300 * MB);
        assert!(!p.is_coming(300 * MB).await);
        let first = p.take(&player).await.unwrap();
        let second = p.take(&player).await.unwrap();
        assert_eq!(first.position(), 300 * MB);
        assert_eq!(second.position(), 300 * MB + WATCH_PIECE_BYTES);
        assert!(p.is_coming(300 * MB + 10).await);
        assert_covers(&p, size).await;

        // The first two are over: available in a row, and joined together
        for piece in [&first, &second] {
            piece.current.store(piece.last() + 1, Ordering::SeqCst);
            piece.done.store(true, Ordering::SeqCst);
            p.release(piece);
        }
        let until = 300 * MB + 2 * WATCH_PIECE_BYTES;
        assert_eq!(p.available_until(300 * MB + 5).await, until);
        assert_eq!(p.available_until(0).await, 0);
        let count = p.states().await.len();
        assert_eq!(p.take(&player).await.unwrap().position(), until);
        assert!(p.states().await.len() <= count);

        // After the end of the file, the beginning
        player.follow(size - 1);
        assert_eq!(p.take(&player).await.unwrap().position(), size - 1);
        assert_eq!(p.take(&player).await.unwrap().position(), 0);
        assert_covers(&p, size).await;
        let _ = std::fs::remove_file(path);
    }
}
