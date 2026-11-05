use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use tokio::runtime::Handle;

// https://www.dropbox.com/developers/reference/content-hash?_tk=guides_lp&_ad=deepdive3&_camp=content_hash
pub const BLOCK_SIZE: usize = 4 * 1024 * 1024;

pub struct DropboxContentHasher {
    overall_hasher: Sha256,
    current_block: Vec<u8>,
}

impl DropboxContentHasher {
    pub fn new() -> Self {
        Self {
            overall_hasher: Sha256::new(),
            current_block: Vec::with_capacity(BLOCK_SIZE),
        }
    }

    async fn drain_queue(
        block_hashes: &mut VecDeque<tokio::task::JoinHandle<sha2::digest::Output<Sha256>>>,
        max_length_after: usize,
        overall_hasher: &mut Sha256,
    ) {
        while block_hashes.len() > max_length_after {
            if let Some(block_hash) = block_hashes.pop_front() {
                overall_hasher.update(block_hash.await.expect("block hashing task failed"));
            }
        }
    }

    pub async fn update(&mut self, data: &[&[u8]]) {
        // we wouldn't gain anything by spawning more tasks than the number of workers available
        let max_parallelism = Handle::current().metrics().num_workers();
        let mut block_hashes = VecDeque::new();

        for piece in data {
            let mut remaining_data = *piece;
            while !remaining_data.is_empty() {
                let space_in_block = BLOCK_SIZE - self.current_block.len();
                let (head, rest) =
                    remaining_data.split_at(::std::cmp::min(remaining_data.len(), space_in_block));
                self.current_block.extend_from_slice(head);
                remaining_data = rest;

                if self.current_block.len() == BLOCK_SIZE {
                    let block =
                        std::mem::replace(&mut self.current_block, Vec::with_capacity(BLOCK_SIZE));
                    block_hashes
                        .push_back(tokio::task::spawn_blocking(move || Sha256::digest(block)));
                    // limit the number of parallel tasks because each task consumes over 4 MB of memory
                    DropboxContentHasher::drain_queue(
                        &mut block_hashes,
                        max_parallelism,
                        &mut self.overall_hasher,
                    )
                    .await;
                }
            }
        }

        DropboxContentHasher::drain_queue(&mut block_hashes, 0, &mut self.overall_hasher).await;
    }

    pub fn finalize(mut self) -> sha2::digest::Output<Sha256> {
        if !self.current_block.is_empty() {
            self.overall_hasher
                .update(Sha256::digest(self.current_block));
        }
        self.overall_hasher.finalize()
    }
}

impl Default for DropboxContentHasher {
    fn default() -> Self {
        Self::new()
    }
}

pub fn format_dropbox_content_hash(hash: &sha2::digest::Output<Sha256>) -> String {
    hex::encode(hash)
}
