use std::collections::BTreeMap;

use anyhow::Result;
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
    for p in partitions {
        let pc = client
            .partition_client(topic, p, UnknownTopicHandling::Retry)
            .await?;
        let mut offset = pc.get_offset(OffsetAt::Earliest).await?;
        let end = pc.get_offset(OffsetAt::Latest).await?;
        while offset < end {
            let (records, _) = pc.fetch_records(offset, 1..10_000_000, 1_000).await?;
            if records.is_empty() {
                break;
            }
            for r in records {
                if r.offset >= end {
                    break;
                }
                offset = r.offset + 1;
                out.extend(r.record.value);
            }
        }
    }
    Ok(out)
}

pub async fn publish(client: &Client, topic: &str, key: &str, values: Vec<Vec<u8>>) -> Result<()> {
    if !client.list_topics().await?.iter().any(|t| t.name == topic) {
        let _ = client
            .controller_client()?
            .create_topic(topic, 1, 1, 5_000)
            .await;
    }
    let pc = client
        .partition_client(topic, 0, UnknownTopicHandling::Retry)
        .await?;
    let records = values
        .into_iter()
        .map(|v| Record {
            key: Some(key.as_bytes().to_vec()),
            value: Some(v),
            headers: BTreeMap::new(),
            timestamp: chrono::Utc::now(),
        })
        .collect();
    pc.produce(records, Compression::NoCompression).await?;
    Ok(())
}
