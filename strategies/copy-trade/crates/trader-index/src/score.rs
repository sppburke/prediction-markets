//! One-sided 5% lower confidence bound of a mean.

use rust_decimal::{Decimal, MathematicalOps};
use rust_decimal_macros::dec;

/// Exact Decimal core of LCB_5pct = mean − 1.645 × stderr.
///
/// `stderr = sqrt(variance / n)` using `Decimal::sqrt()` (maths feature).
/// Returns `None` below two samples because the score is undefined.
pub fn lcb_5pct_decimal(samples: &[Decimal]) -> Option<Decimal> {
    if samples.len() < 2 {
        return None;
    }
    let sample_count = u64::try_from(samples.len()).ok()?;
    let n_dec = Decimal::from(sample_count);
    let mean = samples
        .iter()
        .copied()
        .fold(Decimal::ZERO, |acc, sample| acc + sample)
        / n_dec;
    let variance = samples.iter().copied().fold(Decimal::ZERO, |acc, sample| {
        let diff = sample - mean;
        acc + diff * diff
    }) / n_dec;

    // stderr = sqrt(variance / n); sqrt requires the `maths` feature.
    let stderr = (variance / n_dec).sqrt().unwrap_or(Decimal::ZERO);

    // Subtract the positive 95th-percentile normal quantile (≈1.645) for a one-sided 5% lower bound.
    Some(mean - dec!(1.645) * stderr)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lcb_5pct_known_value() {
        // mean 0.02, variance 0.0004, stderr sqrt(0.0004 / 4) = 0.01 → 0.02 − 1.645 × 0.01.
        let samples = [dec!(0), dec!(0), dec!(0.04), dec!(0.04)];
        assert_eq!(lcb_5pct_decimal(&samples), Some(dec!(0.00355)));
        // Without variance the bound is the mean.
        let constant = [dec!(0.01), dec!(0.01)];
        assert_eq!(lcb_5pct_decimal(&constant), Some(dec!(0.01)));
    }

    #[test]
    fn lcb_5pct_is_undefined_below_two_samples() {
        assert_eq!(lcb_5pct_decimal(&[dec!(0.05)]), None);
        assert_eq!(lcb_5pct_decimal(&[]), None);
    }
}
