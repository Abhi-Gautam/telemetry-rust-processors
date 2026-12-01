//! H10 historical_delivery_reconciliation: latest delivered_at by event time wins per order; corrections = distinct delivered_at values - 1, so an identical replay is not a correction.
//! Port of `demo.telemetry.jobs.H10HistoricalDeliveryReconciliation`.
//! OWNER DECISION (Delivery operations owner): may a replay issue corrections downstream?

use std::collections::{BTreeMap, BTreeSet};

use telemetry_core::{dedupe, latest_by, of_type, row, Consumer, Event, Job, Row};

pub struct H10;
pub static JOB: H10 = H10;

impl Job for H10 {
    fn id(&self) -> &'static str {
        "H10"
    }
    fn name(&self) -> &'static str {
        "historical_delivery_reconciliation"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Warranty
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        let deliveries: Vec<&Event> = dedupe(of_type(events, &["delivery"]))
            .into_iter()
            .filter(|e| e.payload.order_id.is_some() && e.payload.delivered_at.is_some())
            .collect();
        let mut distinct: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
        for e in &deliveries {
            if let (Some(order), Some(at)) = (
                e.payload.order_id.as_deref(),
                e.payload.delivered_at.as_deref(),
            ) {
                distinct.entry(order).or_default().insert(at);
            }
        }
        latest_by(deliveries.iter().copied(), |e: &Event| {
            e.payload.order_id.clone().unwrap_or_default()
        })
        .into_iter()
        .map(|(order, e)| {
            row! {
                "order_id" => &order,
                "vehicle_id" => &e.vehicle_id,
                "delivered_at" => &e.payload.delivered_at,
                "corrections" => distinct[order.as_str()].len() - 1,
            }
        })
        .collect()
    }
}
