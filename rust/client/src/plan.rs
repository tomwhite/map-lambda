//! How a call is divided: how many dispatchers, which inputs each one
//! gets, and how much of the concurrency goes with them.
//!
//! All of it decided before anything is invoked, so a call that could not
//! have worked costs nothing.

use crate::Error;
use map_lambda_protocol::{MAX_IN_FLIGHT, MAX_IN_FLIGHT_LOCAL};

/// The fewest dispatchers that can hold `concurrency` in flight.
pub(crate) fn dispatchers_for(concurrency: usize, local: bool) -> usize {
    concurrency.div_ceil(carried(local)).max(1)
}

/// `concurrency` in flight, split as evenly as possible across `count`
/// dispatchers. Remainders go to the earliest partitions, which are
/// also the ones [`partitions`] gives an extra input.
///
/// Refuses a share more than one dispatcher can carry, which a local
/// one can far less of: it would not fail, just queue, and `check` would
/// only say so once the slow call had happened.
pub(crate) fn shares(concurrency: usize, count: usize, local: bool) -> Result<Vec<usize>, Error> {
    if count == 0 {
        return Err(Error::NoDispatchers);
    }
    if concurrency < count {
        return Err(Error::ConcurrencyTooSmall {
            concurrency,
            dispatchers: count,
        });
    }
    let (base, extra) = (concurrency / count, concurrency % count);
    let carries = carried(local);
    let widest = base + usize::from(extra > 0);
    if widest > carries {
        return Err(Error::TooMuchInFlight {
            concurrency,
            dispatchers: count,
            widest,
            carries,
            holder: if local { "a local dispatcher" } else { "one" },
            need: dispatchers_for(concurrency, local),
        });
    }
    Ok((0..count).map(|i| base + usize::from(i < extra)).collect())
}

/// How a call's inputs are divided among its dispatchers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Partitioning {
    /// Dealt round-robin: dispatcher `k` gets `inputs[k::count]`. Inputs
    /// often get cheaper towards the end (a grid enumerated in C order
    /// puts its edge cases last), and striding spreads them evenly.
    #[default]
    Strided,
    /// In runs: dispatcher `k` gets the `k`th run of consecutive inputs,
    /// the earliest runs one longer when they don't divide evenly. For
    /// inputs that come in groups to be combined together.
    Contiguous,
}

/// The inputs, divided into `count` partitions as `how` says.
pub(crate) fn partitions<T>(inputs: Vec<T>, count: usize, how: Partitioning) -> Vec<Vec<T>> {
    let n = inputs.len();
    let mut partitions: Vec<Vec<T>> = (0..count).map(|_| Vec::new()).collect();
    for (index, input) in inputs.into_iter().enumerate() {
        let partition = match how {
            Partitioning::Strided => index % count,
            Partitioning::Contiguous => run_of(index, n, count),
        };
        partitions[partition].push(input);
    }
    partitions
}

/// Which of `count` contiguous runs of `n` inputs holds `index`.
fn run_of(index: usize, n: usize, count: usize) -> usize {
    let (base, extra) = (n / count, n % count);
    let long = extra * (base + 1);
    if index < long {
        index / (base + 1)
    } else {
        extra + (index - long) / base
    }
}

fn carried(local: bool) -> usize {
    if local {
        MAX_IN_FLIGHT_LOCAL
    } else {
        MAX_IN_FLIGHT
    }
}

#[cfg(test)]
mod tests {
    use super::{dispatchers_for, partitions, shares, Partitioning};
    use map_lambda_protocol::{MAX_IN_FLIGHT, MAX_IN_FLIGHT_LOCAL};

    #[test]
    fn auto_takes_the_fewest_dispatchers_that_hold_the_concurrency() {
        assert_eq!(dispatchers_for(1, false), 1);
        assert_eq!(dispatchers_for(900, false), 1);
        assert_eq!(dispatchers_for(MAX_IN_FLIGHT, false), 1);
        assert_eq!(dispatchers_for(MAX_IN_FLIGHT + 1, false), 2);
        assert_eq!(dispatchers_for(5000, false), 4);
        // a local dispatcher carries one connection's worth, so it needs more
        assert_eq!(dispatchers_for(500, true), 5);
    }

    #[test]
    fn concurrency_is_split_with_the_remainder_to_the_earliest() {
        assert_eq!(
            shares(500, 8, false).expect("splits"),
            [63, 63, 63, 63, 62, 62, 62, 62]
        );
        assert_eq!(shares(4, 4, false).expect("splits"), [1, 1, 1, 1]);
    }

    /// Silently giving a dispatcher zero in flight would hang it.
    #[test]
    fn a_concurrency_too_small_to_split_is_refused() {
        for concurrency in [0, 1, 3] {
            let refused = shares(concurrency, 4, false).expect_err("refused");
            assert!(refused.to_string().contains("too small to split"));
        }
    }

    #[test]
    fn at_least_one_dispatcher_is_needed() {
        let refused = shares(500, 0, false).expect_err("refused");
        assert!(refused.to_string().contains("at least one dispatcher"));
    }

    /// The call would work, just several times slower, so nothing else
    /// would report it.
    #[test]
    fn a_share_no_dispatcher_could_carry_is_refused() {
        assert_eq!(
            shares(MAX_IN_FLIGHT, 1, false).expect("fits"),
            [MAX_IN_FLIGHT]
        );
        assert_eq!(
            shares(MAX_IN_FLIGHT * 2, 2, false).expect("fits"),
            [MAX_IN_FLIGHT; 2]
        );

        let one_over = shares(MAX_IN_FLIGHT + 1, 1, false).expect_err("refused");
        assert!(one_over
            .to_string()
            .contains("more than the 1600 one can carry"));
        // the remainder lands on the earliest share, so this is over by one there
        let over_there = shares(MAX_IN_FLIGHT * 2 + 1, 2, false).expect_err("refused");
        assert!(over_there
            .to_string()
            .contains("Use at least 3 dispatchers"));
    }

    #[test]
    fn a_local_dispatcher_carries_one_connections_worth() {
        assert!(shares(MAX_IN_FLIGHT_LOCAL, 1, true).is_ok());
        let refused = shares(MAX_IN_FLIGHT_LOCAL + 1, 1, true).expect_err("refused");
        assert!(refused
            .to_string()
            .contains("more than the 100 a local dispatcher can carry"));
        // the same share is fine against real Lambda
        assert!(shares(MAX_IN_FLIGHT_LOCAL + 1, 1, false).is_ok());
    }

    #[test]
    fn partitions_are_strided_and_between_them_cover_every_input() {
        let partitions = partitions((0..10).collect(), 3, Partitioning::Strided);

        assert_eq!(partitions, [vec![0, 3, 6, 9], vec![1, 4, 7], vec![2, 5, 8]]);
    }

    #[test]
    fn contiguous_partitions_are_runs_with_the_remainder_in_the_earliest() {
        let partitions = partitions((0..11).collect(), 4, Partitioning::Contiguous);

        assert_eq!(
            partitions,
            [vec![0, 1, 2], vec![3, 4, 5], vec![6, 7, 8], vec![9, 10]]
        );
    }

    #[test]
    fn more_dispatchers_than_inputs_leaves_some_with_nothing() {
        for how in [Partitioning::Strided, Partitioning::Contiguous] {
            let partitions = partitions(vec![0, 1], 5, how);
            assert_eq!(
                partitions.iter().map(Vec::len).collect::<Vec<_>>(),
                [1, 1, 0, 0, 0]
            );
        }
    }
}
