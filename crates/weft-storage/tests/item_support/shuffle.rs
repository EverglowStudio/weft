/// Independent ordering oracle for the public seeded 64-bit shuffle.
pub fn key(seed: u64, id: &str) -> i64 {
    let mut uuid = b"weft-item-shuffle-v2:".to_vec();
    uuid.extend(uuid::Uuid::parse_str(id).unwrap().as_bytes());
    let base = u64::from_be_bytes(blake3::hash(&uuid).as_bytes()[..8].try_into().unwrap());
    let seed = blake3::hash(&seed.to_be_bytes());
    let mask = u64::from_be_bytes(seed.as_bytes()[..8].try_into().unwrap());
    (base.rotate_left(1 + u32::from(seed.as_bytes()[8] % 63)) ^ mask) as i64
}
