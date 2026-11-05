use arbitrary::{Arbitrary, Unstructured};
use dropbox_importer::dropbox_content_hash::{DropboxContentHasher, BLOCK_SIZE};
use pretty_assertions::assert_eq;

#[derive(Arbitrary)]
struct Piece {
    data: Vec<u8>,
    extend_by: usize,
}

impl Piece {
    fn try_extend(mut pieces: Vec<Piece>, max_total_size: usize) -> Option<Vec<Vec<u8>>> {
        let mut total_size: usize = 0;
        for piece in pieces.iter() {
            total_size = total_size.checked_add(piece.data.len())?;
            total_size = total_size.checked_add(piece.extend_by)?;
            if total_size >= max_total_size {
                return None;
            }
        }
        for piece in pieces.iter_mut() {
            piece.data.resize(piece.data.len() + piece.extend_by, 0);
        }
        Some(pieces.into_iter().map(|piece| piece.data).collect())
    }
}

pub fn fuzz_function(data: &[u8]) -> bool {
    let mut unstructured = Unstructured::new(data);
    let pieces: Vec<Vec<u8>> = match Piece::try_extend(
        match unstructured.arbitrary() {
            Ok(success) => success,
            Err(_) => return false,
        },
        BLOCK_SIZE * 3,
    ) {
        Some(pieces) => pieces,
        None => return false,
    };
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let parallel_digest = {
                let mut hasher = DropboxContentHasher::new();
                hasher
                    .update(
                        pieces
                            .iter()
                            .map(|element| element.as_slice())
                            .collect::<Vec<&[u8]>>()
                            .as_slice(),
                    )
                    .await;
                hasher.finalize()
            };
            let serial_digest = {
                let mut hasher = DropboxContentHasher::new();
                for piece in &pieces {
                    hasher.update(&[piece.as_slice()]).await;
                }
                hasher.finalize()
            };
            assert_eq!(parallel_digest, serial_digest);
            let concatenated_digest = {
                let mut hasher = DropboxContentHasher::new();
                let concatenated = pieces.concat();
                hasher.update(&[concatenated.as_slice()]).await;
                hasher.finalize()
            };
            assert_eq!(parallel_digest, concatenated_digest);
        });
    true
}

#[test]
fn trivial_test_for_coverage() {
    assert!(fuzz_function(&[0]));
}
