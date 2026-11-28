//! How many threads to use for processing (workers) and parsing (parsers).
//!
//! Workers and parsers run at the same time, so together they shouldn't ask
//! for more than the machine has: oversubscribing measurably slowed the
//! benchmark (`scripts/bench.sh`). Parsing is the heavier stage, so by
//! default it gets 75% of the CPUs and processing gets 25%. That split also
//! matched the fastest configurations measured on an 8-core machine.

/// CPUs available to this process (1 if that can't be determined).
pub fn available() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

/// Resolves `(workers, parsers)` from the CPU count and whatever the user
/// set. Anything not set fills the CPUs the other stage leaves, and
/// neither count is ever below 1.
pub fn split(cpus: usize, workers: Option<usize>, parsers: Option<usize>) -> (usize, usize) {
    let rest = |taken: usize| cpus.saturating_sub(taken).max(1);
    match (workers.map(|w| w.max(1)), parsers.map(|p| p.max(1))) {
        (Some(w), Some(p)) => (w, p),
        (Some(w), None) => (w, rest(w)),
        (None, Some(p)) => (rest(p), p),
        (None, None) => {
            let w = (cpus / 4).max(1);
            (w, rest(w))
        }
    }
}

/// The default split for this machine.
pub fn default_split() -> (usize, usize) {
    split(available(), None, None)
}

#[cfg(test)]
mod tests {
    use super::split;

    #[test]
    fn default_is_a_quarter_workers_three_quarters_parsers() {
        assert_eq!(split(8, None, None), (2, 6));
        assert_eq!(split(16, None, None), (4, 12));
        assert_eq!(split(4, None, None), (1, 3));
    }

    #[test]
    fn small_machines_still_get_one_of_each() {
        assert_eq!(split(1, None, None), (1, 1));
        assert_eq!(split(2, None, None), (1, 1));
        assert_eq!(split(3, None, None), (1, 2));
    }

    #[test]
    fn an_explicit_count_leaves_the_rest_to_the_other_stage() {
        assert_eq!(split(8, Some(3), None), (3, 5));
        assert_eq!(split(8, None, Some(7)), (1, 7));
        assert_eq!(split(8, Some(10), None), (10, 1));
        assert_eq!(split(8, Some(4), Some(8)), (4, 8));
    }

    #[test]
    fn zero_is_raised_to_one() {
        assert_eq!(split(8, Some(0), Some(0)), (1, 1));
        assert_eq!(split(8, Some(0), None), (1, 7));
    }
}
