use std::collections::{BTreeMap, HashMap};

use crate::Event;

/// Events whose `event_type` is one of `types`.
pub fn of_type<'a>(events: &'a [Event], types: &[&str]) -> Vec<&'a Event> {
    events
        .iter()
        .filter(|e| types.contains(&e.event_type.as_str()))
        .collect()
}

/// At-least-once delivery: keep one copy per `event_id` (lowest `seq`), like `Common.dedupe`.
pub fn dedupe<'a>(events: impl IntoIterator<Item = &'a Event>) -> Vec<&'a Event> {
    let mut first: HashMap<&str, &Event> = HashMap::new();
    let mut order: Vec<&str> = Vec::new();
    for e in events {
        match first.get(e.event_id.as_str()) {
            Some(prev) if prev.seq <= e.seq => {}
            Some(_) => {
                first.insert(&e.event_id, e);
            }
            None => {
                order.push(&e.event_id);
                first.insert(&e.event_id, e);
            }
        }
    }
    order.into_iter().map(|id| first[id]).collect()
}

/// Latest event per key by (event time, producer seq), like `Common.latestBy`. Arrival order never wins.
/// An unparseable event time ranks below every valid one (Spark orders null last in `desc`).
/// Exact (time, seq) ties between distinct events break on the larger `event_id`, so the result never
/// depends on arrival order. The producer contract makes `seq` unique per vehicle, and Spark's
/// `row_number` result for such ties is unspecified, so the reference has no such case.
pub fn latest_by<'a, K: Ord>(
    events: impl IntoIterator<Item = &'a Event>,
    key: impl Fn(&Event) -> K,
) -> BTreeMap<K, &'a Event> {
    let mut out: BTreeMap<K, &Event> = BTreeMap::new();
    for e in events {
        let k = key(e);
        match out.get(&k) {
            Some(cur)
                if (cur.ts_opt(), cur.seq, &cur.event_id) >= (e.ts_opt(), e.seq, &e.event_id) => {}
            _ => {
                out.insert(k, e);
            }
        }
    }
    out
}

/// Spark `round(x, dp)`: HALF_UP on the decimal representation of the double.
pub fn round_half_up(v: f64, dp: u32) -> f64 {
    if !v.is_finite() {
        return v;
    }
    let s = format!("{v}");
    let (neg, digits) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.as_str()),
    };
    let (int_part, frac_part) = digits.split_once('.').unwrap_or((digits, ""));
    if frac_part.len() <= dp as usize {
        return v;
    }
    let keep = format!("{int_part}{}", &frac_part[..dp as usize]);
    let mut n: u128 = keep.parse().expect("finite double digits");
    if frac_part.as_bytes()[dp as usize] >= b'5' {
        n += 1;
    }
    let r = n as f64 / 10f64.powi(dp as i32);
    if neg {
        -r
    } else {
        r
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_ties_do_not_depend_on_arrival() {
        let ev = |id: &str| -> Event {
            serde_json::from_value(
                serde_json::json!({"event_id": id, "vehicle_id": "V", "event_type": "t",
                "event_time": "2026-11-02T08:00:00Z", "seq": 1}),
            )
            .unwrap()
        };
        let (a, b) = (ev("a"), ev("b"));
        assert_eq!(
            latest_by([&a, &b], |e| e.vehicle_id.clone())["V"].event_id,
            "b"
        );
        assert_eq!(
            latest_by([&b, &a], |e| e.vehicle_id.clone())["V"].event_id,
            "b"
        );
    }

    #[test]
    fn rounds_half_up_like_spark() {
        assert_eq!(round_half_up(2.345, 2), 2.35);
        assert_eq!(round_half_up(12.825, 2), 12.83);
        assert_eq!(round_half_up(-1.005, 2), -1.01);
        assert_eq!(round_half_up(3000.0, 3), 3000.0);
    }
}
