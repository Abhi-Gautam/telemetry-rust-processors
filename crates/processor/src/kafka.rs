use std::collections::BTreeMap;

use anyhow::{bail, Result};
use rskafka::{
    client::{
        partition::{Compression, OffsetAt, UnknownTopicHandling},
        Client, ClientBuilder,
    },
    record::Record,
};

pub async fn connect(bootstrap: &str) -> Result<Client> {
    Ok(
        ClientBuilder::new(bootstrap.split(',').map(str::to_string).collect())
            .build()
            .await?,
    )
}

/// Upper bound on records read per cycle; a larger topic fails the cycle instead of exhausting memory.
const MAX_RECORDS: usize = 1_000_000;
/// Upper bound on value bytes read per cycle.
const MAX_READ_BYTES: usize = 256 * 1024 * 1024;
/// Records are produced in batches below this many value bytes, well under the broker's message size limit.
const MAX_BATCH_BYTES: usize = 512 * 1024;

/// Rust output must never be written to a Spark topic, in any letter case.
pub fn ensure_not_spark(topic: &str) -> Result<()> {
    if topic.to_ascii_lowercase().starts_with("spark.") {
        bail!("refusing to write Rust output to Spark topics ({topic})");
    }
    Ok(())
}

/// All record values currently in `topic`, from the earliest offset to the high watermark at call time.
pub async fn read_bounded(client: &Client, topic: &str) -> Result<Vec<Vec<u8>>> {
    let partitions: Vec<i32> = client
        .list_topics()
        .await?
        .into_iter()
        .find(|t| t.name == topic)
        .map(|t| t.partitions.into_iter().collect())
        .unwrap_or_default();
    let mut out = Vec::new();
    let mut bytes = 0usize;
    for p in partitions {
        let pc = client
            .partition_client(topic, p, UnknownTopicHandling::Retry)
            .await?;
        let mut offset = pc.get_offset(OffsetAt::Earliest).await?;
        let end = pc.get_offset(OffsetAt::Latest).await?;
        while offset < end {
            let (records, _) = pc.fetch_records(offset, 1..10_000_000, 1_000).await?;
            let start = offset;
            for r in records {
                if r.offset >= end {
                    break;
                }
                offset = r.offset + 1;
                if let Some(v) = r.record.value {
                    bytes += v.len();
                    out.push(v);
                }
                if out.len() > MAX_RECORDS || bytes > MAX_READ_BYTES {
                    bail!("{topic} holds more than {MAX_RECORDS} records or {MAX_READ_BYTES} bytes; refusing to buffer them in one cycle");
                }
            }
            // Nothing below `end` was returned (e.g. only transaction markers remain): the range is done.
            if offset == start {
                break;
            }
        }
    }
    Ok(out)
}

pub async fn publish(client: &Client, topic: &str, key: &str, values: Vec<Vec<u8>>) -> Result<()> {
    ensure_not_spark(topic)?;
    if !client.list_topics().await?.iter().any(|t| t.name == topic) {
        let _ = client
            .controller_client()?
            .create_topic(topic, 1, 1, 5_000)
            .await;
    }
    let pc = client
        .partition_client(topic, 0, UnknownTopicHandling::Retry)
        .await?;
    for batch in batches(values, MAX_BATCH_BYTES) {
        let records = batch
            .into_iter()
            .map(|v| Record {
                key: Some(key.as_bytes().to_vec()),
                value: Some(v),
                headers: BTreeMap::new(),
                timestamp: chrono::Utc::now(),
            })
            .collect();
        pc.produce(records, Compression::NoCompression).await?;
    }
    Ok(())
}

/// Splits values into consecutive batches of at most `max_bytes` value bytes (a larger single value gets its
/// own batch). Order is preserved.
fn batches(values: Vec<Vec<u8>>, max_bytes: usize) -> Vec<Vec<Vec<u8>>> {
    let mut out: Vec<Vec<Vec<u8>>> = Vec::new();
    let mut bytes = 0;
    for v in values {
        if out.is_empty() || (bytes + v.len() > max_bytes && bytes > 0) {
            out.push(Vec::new());
            bytes = 0;
        }
        bytes += v.len();
        out.last_mut().unwrap().push(v);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batches_respect_the_byte_limit_and_keep_order() {
        let values: Vec<Vec<u8>> = (0..10u8).map(|i| vec![i; 4]).collect();
        let b = batches(values.clone(), 10);
        assert_eq!(b.len(), 5);
        assert!(b
            .iter()
            .all(|x| x.iter().map(Vec::len).sum::<usize>() <= 10));
        assert_eq!(b.concat(), values);
        assert_eq!(batches(vec![vec![0; 20]], 10).len(), 1);
        assert!(batches(Vec::new(), 10).is_empty());
    }
}
