pub mod corpus;
pub mod lsm;
pub mod search;
pub mod sql;
pub mod workload;

// A token is a maximal ASCII alphanumeric run. Oversized runs are discarded.
pub fn token_runs(text: &[u8]) -> impl Iterator<Item = (usize, &[u8])> {
    let mut offset = 0;
    text.split(|byte| !byte.is_ascii_alphanumeric())
        .filter_map(move |run| {
            let start = offset;
            offset += run.len() + 1;
            (2..=64).contains(&run.len()).then_some((start, run))
        })
}

pub fn tokenize(text: &[u8], emit: &mut dyn FnMut(&str)) {
    let mut lowercase = [0; 64];
    for (_, run) in token_runs(text) {
        let token = &mut lowercase[..run.len()];
        token.copy_from_slice(run);
        token.make_ascii_lowercase();
        emit(std::str::from_utf8(token).expect("ASCII token"));
    }
}
