//! 0/1 knapsack used to choose which cache entries go into a backpack.
//!
//! Each candidate has a weight (its encoded size in bytes) and a value
//! (`p_i * s_i`: probability of being used times the saving when used).
//! [`select`] picks a subset whose total weight never exceeds the capacity.
//!
//! * When the dynamic-programming table is small enough (at most
//!   [`DP_CELL_LIMIT`] cells after scaling weights by a granularity of at most
//!   [`MAX_GRANULARITY`] bytes), weights are rounded **up** to the granularity
//!   and the capacity rounded down, so every DP solution is feasible. With a
//!   granularity of 1 (`n * cap <= DP_CELL_LIMIT`) the result is optimal.
//! * The greedy solution (by value density, skipping items that no longer fit)
//!   and the best single item are always computed too; the best of all
//!   candidates is returned. Greedy-or-best-single alone is a
//!   1/2-approximation, so the result is always at least half the optimum.

/// Largest DP table (items x scaled capacity) [`select`] builds.
pub const DP_CELL_LIMIT: usize = 1_000_000;
/// Coarsest weight granularity (bytes) for which [`select`] still uses DP.
pub const MAX_GRANULARITY: usize = 16;

/// A knapsack candidate.
#[derive(Clone, Copy, Debug)]
pub struct Cand {
    /// Weight in bytes.
    pub weight: usize,
    /// Value, `p_i * s_i` (expected to be finite and `>= 0`).
    pub value: f64,
}

/// Indices (ascending) of a subset with total weight `<= cap` maximizing the
/// total value, exactly when the instance is small and within a factor 1/2
/// otherwise.
///
/// Items heavier than `cap`, and items whose value is not a finite positive
/// number, are never chosen. Zero-weight items with positive value are always
/// chosen.
pub fn select(c: &[Cand], cap: usize) -> Vec<usize> {
    let mut free = Vec::new();
    let mut eligible = Vec::new();
    for (i, cand) in c.iter().enumerate() {
        if !(cand.value.is_finite() && cand.value > 0.0) || cand.weight > cap {
            continue;
        }
        if cand.weight == 0 {
            free.push(i);
        } else {
            eligible.push(i);
        }
    }

    let mut best = greedy(c, &eligible, cap);
    if let Some(dp) = dynamic(c, &eligible, cap)
        && total_value(c, &dp) > total_value(c, &best)
    {
        best = dp;
    }
    best.extend(free);
    best.sort_unstable();
    best
}

/// Sum of the values of the selected indices.
pub fn total_value(c: &[Cand], selected: &[usize]) -> f64 {
    selected.iter().map(|&i| c[i].value).sum()
}

/// Sum of the weights of the selected indices.
pub fn total_weight(c: &[Cand], selected: &[usize]) -> usize {
    selected.iter().map(|&i| c[i].weight).sum()
}

/// Greedy by density plus best single item; returns the better of the two.
fn greedy(c: &[Cand], eligible: &[usize], cap: usize) -> Vec<usize> {
    let density = |i: usize| c[i].value / c[i].weight as f64;
    let mut order = eligible.to_vec();
    order.sort_by(|&a, &b| density(b).total_cmp(&density(a)));

    let mut left = cap;
    let mut chosen = Vec::new();
    let mut chosen_value = 0.0;
    for i in order {
        if c[i].weight <= left {
            left -= c[i].weight;
            chosen_value += c[i].value;
            chosen.push(i);
        }
    }

    let single = eligible
        .iter()
        .copied()
        .max_by(|&a, &b| c[a].value.total_cmp(&c[b].value));
    match single {
        Some(s) if c[s].value > chosen_value => vec![s],
        _ => chosen,
    }
}

/// Dynamic programming over scaled weights; `None` when the table would be
/// too large or the granularity too coarse.
fn dynamic(c: &[Cand], eligible: &[usize], cap: usize) -> Option<Vec<usize>> {
    let n = eligible.len();
    if n == 0 {
        return Some(Vec::new());
    }
    let per_item = DP_CELL_LIMIT / n;
    if per_item == 0 {
        return None;
    }
    let granularity = cap.div_ceil(per_item).max(1);
    if granularity > MAX_GRANULARITY {
        return None;
    }
    // Rounding weights up and capacity down keeps every DP solution feasible:
    // sum(w) <= g * sum(ceil(w / g)) <= g * floor(cap / g) <= cap.
    let width = cap / granularity + 1;
    let weights: Vec<usize> = eligible
        .iter()
        .map(|&i| c[i].weight.div_ceil(granularity))
        .collect();

    let mut best = vec![0.0f64; width];
    let mut take = vec![false; n * width];
    for (k, &i) in eligible.iter().enumerate() {
        let w = weights[k];
        if w >= width {
            continue;
        }
        let v = c[i].value;
        let row = &mut take[k * width..(k + 1) * width];
        for room in (w..width).rev() {
            let candidate = best[room - w] + v;
            if candidate > best[room] {
                best[room] = candidate;
                row[room] = true;
            }
        }
    }

    let mut room = width - 1;
    let mut chosen = Vec::new();
    for k in (0..n).rev() {
        if take[k * width + room] {
            chosen.push(eligible[k]);
            room -= weights[k];
        }
    }
    Some(chosen)
}
