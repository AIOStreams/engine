//! BEP 52's SHA-256 merkle trees: a file's 16 KiB blocks are the leaves, padded with
//! zero hashes to a power of two.

use sha2::{Digest as _, Sha256};

pub const LEAF: u64 = 16384;

pub type Node = [u8; 32];

pub fn parent(left: &Node, right: &Node) -> Node {
    let mut h = Sha256::new();
    h.update(left);
    h.update(right);
    h.finalize().into()
}

/// The root over `width` nodes (a power of two): `nodes`, then `pad` for the rest.
pub fn root(nodes: &[Node], width: usize, pad: Node) -> Node {
    debug_assert!(width.is_power_of_two() && nodes.len() <= width);
    let (mut layer, mut pad, mut width) = (nodes.to_vec(), pad, width);
    while width > 1 {
        if !layer.len().is_multiple_of(2) {
            layer.push(pad);
        }
        layer = layer
            .as_chunks()
            .0
            .iter()
            .map(|[l, r]| parent(l, r))
            .collect();
        pad = parent(&pad, &pad);
        width /= 2;
    }
    layer.first().copied().unwrap_or(pad)
}

/// The root of `2^levels` zero leaves.
pub fn zeros(levels: u32) -> Node {
    (0..levels).fold([0; 32], |h, _| parent(&h, &h))
}

/// The root over `data`'s blocks, padded with zero leaves to `leaves`.
pub fn data_root(data: &[u8], leaves: u32) -> Node {
    let blocks: Vec<Node> = data
        .chunks(LEAF as usize)
        .map(|b| Sha256::digest(b).into())
        .collect();
    root(&blocks, leaves as usize, [0; 32])
}

pub fn sha256(data: &[u8]) -> Node {
    Sha256::digest(data).into()
}

/// The root that `nodes`, starting at `index` of their layer, and the uncles above them
/// (lowest first) lead to.
pub fn proven_root(nodes: &[Node], index: u32, uncles: &[Node]) -> Node {
    let mut node = root(nodes, nodes.len(), [0; 32]);
    let mut at = index / nodes.len() as u32;
    for uncle in uncles {
        node = match at % 2 {
            0 => parent(&node, uncle),
            _ => parent(uncle, &node),
        };
        at /= 2;
    }
    node
}

/// Each layer of the tree over `layer` padded with `pad` to a power of two, from it up
/// to the root.
pub fn levels(layer: &[Node], pad: Node) -> Vec<Vec<Node>> {
    let mut nodes = layer.to_vec();
    nodes.resize(layer.len().next_power_of_two(), pad);
    let mut out = vec![nodes];
    while out[out.len() - 1].len() > 1 {
        let up = out[out.len() - 1]
            .as_chunks()
            .0
            .iter()
            .map(|[l, r]| parent(l, r))
            .collect();
        out.push(up);
    }
    out
}

/// The uncles proving `count` nodes from `index` of the bottom of `levels`, up to and
/// including level `proof`; none for the levels the nodes themselves cover.
pub fn uncles(levels: &[Vec<Node>], index: u32, count: u32, proof: u32) -> Vec<Node> {
    (count.trailing_zeros()..=proof)
        .map(|level| levels[level as usize][(index >> level) as usize ^ 1])
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proofs_lead_to_the_root() {
        let layer: Vec<Node> = (0..5u8).map(|i| sha256(&[i])).collect();
        let pad = zeros(2);
        let top = root(&layer, 8, pad);
        for (index, count) in [(0, 2), (2, 2), (4, 2), (4, 4), (0, 8)] {
            let width = 8u32;
            let proof = width.trailing_zeros() - 1;
            let mut given = layer.clone();
            given.resize(width as usize, pad);
            let given = &given[index as usize..(index + count) as usize];
            let uncles = uncles(&levels(&layer, pad), index, count, proof);
            assert_eq!(uncles.len() as u32, proof + 1 - count.trailing_zeros());
            assert_eq!(proven_root(given, index, &uncles), top);
        }
    }
}
