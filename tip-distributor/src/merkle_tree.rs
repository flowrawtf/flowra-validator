//! The merkle tree the tip-distribution program verifies claims against.
//!
//! This is Agave's `solana-merkle-tree` with one difference: siblings are hashed in sorted
//! order, so a proof needs no left/right flags and `jito_tip_distribution::merkle_proof::verify`
//! (mirrored in [`crate::jito_sdk::merkle_proof`]) can recompute the root from the leaf and the
//! sibling hashes alone. jito-solana carried this as `MerkleTree::new(items, sorted_hashes)` in
//! the Agave crate through v4.4; the v4.5 Jito patch returned that crate to stock, so the sorted
//! variant lives here, next to the only code that builds such trees.
//!
//! The leaf and intermediate prefixes are the ones the on-chain program uses; the tree layout
//! (odd levels duplicate their last node) is Agave's.

use {solana_hash::Hash, solana_sha256_hasher::hashv};

// We need to discern between leaf and intermediate nodes to prevent trivial second
// pre-image attacks.
// https://flawed.net.nz/2018/02/21/attacking-merkle-trees-with-a-second-preimage-attack
const LEAF_PREFIX: &[u8] = &[0];
const INTERMEDIATE_PREFIX: &[u8] = &[1];

macro_rules! hash_leaf {
    {$d:ident} => {
        hashv(&[LEAF_PREFIX, $d])
    }
}

macro_rules! hash_intermediate {
    {$l:ident, $r:ident} => {
        hashv(&[INTERMEDIATE_PREFIX, $l.as_ref(), $r.as_ref()])
    }
}

#[derive(Default, Debug, Eq, PartialEq)]
pub struct MerkleTree {
    leaf_count: usize,
    nodes: Vec<Hash>,
}

/// One level of a proof: the node, and whichever sibling it was hashed with.
#[derive(Debug, PartialEq, Eq)]
pub struct ProofEntry<'a>(&'a Hash, Option<&'a Hash>, Option<&'a Hash>);

impl<'a> ProofEntry<'a> {
    pub fn new(
        target: &'a Hash,
        left_sibling: Option<&'a Hash>,
        right_sibling: Option<&'a Hash>,
    ) -> Self {
        assert!(left_sibling.is_none() ^ right_sibling.is_none());
        Self(target, left_sibling, right_sibling)
    }

    pub fn get_left_sibling(&self) -> Option<&'a Hash> {
        self.1
    }

    pub fn get_right_sibling(&self) -> Option<&'a Hash> {
        self.2
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Proof<'a>(Vec<ProofEntry<'a>>);

impl<'a> Proof<'a> {
    pub fn push(&mut self, entry: ProofEntry<'a>) {
        self.0.push(entry)
    }

    pub fn get_proof_entries(self) -> Vec<ProofEntry<'a>> {
        self.0
    }
}

/// Hash two siblings in sorted order, the way the tip-distribution program recomputes a root.
fn hash_sorted(a: &Hash, b: &Hash) -> Hash {
    if a <= b {
        hash_intermediate!(a, b)
    } else {
        hash_intermediate!(b, a)
    }
}

impl MerkleTree {
    #[inline]
    fn next_level_len(level_len: usize) -> usize {
        if level_len == 1 {
            0
        } else {
            level_len.div_ceil(2)
        }
    }

    fn calculate_vec_capacity(leaf_count: usize) -> usize {
        // 2n + log2(n+1) is a safe capacity: the most node-consuming case is a full balanced
        // tree of n-1 leaves plus one leaf, which adds a left-only path of tree height.
        if leaf_count > 0 {
            (usize::BITS - leaf_count.leading_zeros()) as usize + 2 * leaf_count + 1
        } else {
            0
        }
    }

    pub fn new<T: AsRef<[u8]>>(items: &[T]) -> Self {
        let cap = MerkleTree::calculate_vec_capacity(items.len());
        let mut mt = MerkleTree {
            leaf_count: items.len(),
            nodes: Vec::with_capacity(cap),
        };

        for item in items {
            let item = item.as_ref();
            let hash = hash_leaf!(item);
            mt.nodes.push(hash);
        }

        let mut level_len = MerkleTree::next_level_len(items.len());
        let mut level_start = items.len();
        let mut prev_level_len = items.len();
        let mut prev_level_start = 0;
        while level_len > 0 {
            for i in 0..level_len {
                let prev_level_idx = 2 * i;
                let lsib = &mt.nodes[prev_level_start + prev_level_idx];
                let rsib = if prev_level_idx + 1 < prev_level_len {
                    &mt.nodes[prev_level_start + prev_level_idx + 1]
                } else {
                    // Duplicate last entry if the level length is odd
                    &mt.nodes[prev_level_start + prev_level_idx]
                };
                mt.nodes.push(hash_sorted(lsib, rsib));
            }
            prev_level_start = level_start;
            prev_level_len = level_len;
            level_start += level_len;
            level_len = MerkleTree::next_level_len(level_len);
        }

        mt
    }

    pub fn get_root(&self) -> Option<&Hash> {
        self.nodes.iter().last()
    }

    pub fn find_path(&self, index: usize) -> Option<Proof<'_>> {
        if index >= self.leaf_count {
            return None;
        }

        let mut level_len = self.leaf_count;
        let mut level_start = 0;
        let mut path = Proof::default();
        let mut node_index = index;
        let mut lsib = None;
        let mut rsib = None;
        while level_len > 0 {
            let level = &self.nodes[level_start..(level_start + level_len)];

            let target = &level[node_index];
            if lsib.is_some() || rsib.is_some() {
                path.push(ProofEntry::new(target, lsib, rsib));
            }
            if node_index.is_multiple_of(2) {
                lsib = None;
                rsib = if node_index + 1 < level.len() {
                    Some(&level[node_index + 1])
                } else {
                    Some(&level[node_index])
                };
            } else {
                lsib = Some(&level[node_index - 1]);
                rsib = None;
            }
            node_index /= 2;

            level_start += level_len;
            level_len = MerkleTree::next_level_len(level_len);
        }
        Some(path)
    }
}

#[cfg(test)]
mod tests {
    use {super::*, crate::jito_sdk::merkle_proof};

    const TEST: &[&[u8]] = &[
        b"my", b"very", b"eager", b"mother", b"just", b"served", b"us", b"nine", b"pizzas",
        b"make", b"prime",
    ];

    #[test]
    fn test_tree_from_empty() {
        let mt = MerkleTree::new::<[u8; 0]>(&[]);
        assert_eq!(mt.get_root(), None);
        assert_eq!(mt.find_path(0), None);
    }

    #[test]
    fn test_tree_from_one() {
        let input = b"test";
        let mt = MerkleTree::new(&[input]);
        let expected = hash_leaf!(input);
        assert_eq!(mt.get_root(), Some(&expected));
    }

    /// Every leaf's sibling path recomputes the root the way the on-chain program does, for
    /// every tree size up to one with an odd level at each height.
    #[test]
    fn test_paths_verify_like_the_program() {
        for len in 1..=TEST.len() {
            let items = &TEST[..len];
            let mt = MerkleTree::new(items);
            let root = mt.get_root().unwrap().to_bytes();
            assert_eq!(mt.find_path(len), None);
            for (i, item) in items.iter().enumerate() {
                let leaf = hash_leaf!(item).to_bytes();
                let proof = crate::get_proof(&mt, i);
                assert!(
                    merkle_proof::verify(proof.clone(), root, leaf),
                    "len {len} leaf {i}"
                );
                // The proof is bound to its leaf.
                let other = b"other";
                let other = hash_leaf!(other).to_bytes();
                assert!(!merkle_proof::verify(proof, root, other));
            }
        }
    }
}
