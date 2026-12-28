//! Optional Kafka protocol collector. The AutoMQ inspector reads internal commit metadata only.
use crate::{
    model::{KAFKA_GROUP, KAFKA_TOPIC},
    protocol::{Event, KafkaOffsets, KafkaPartition},
    store::Store,
};
use chrono::Utc;
use krafka::{
    Kafka,
    admin::{
        AdminClient, DescribeConsumerGroupsOptions, DescribeTopicsOptions, GroupType,
        ListConsumerGroupOffsetsOptions, ListConsumerGroupsOptions, ListOffsetsOptions,
        ListTopicsOptions, OffsetSpec, TopicPartition,
    },
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    time::Duration,
};

mod automq;
mod config;
mod metrics;
use config::Config;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(8);

pub fn start_from_env(store: Store) -> anyhow::Result<Option<tokio::task::JoinHandle<()>>> {
    let Some(config) = Config::from_env()? else {
        return Ok(None);
    };
    println!(
        "Kafka collector | cluster {} | every {}s",
        config.cluster,
        config.interval.as_secs()
    );
    Ok(Some(tokio::spawn(run(store, config))))
}

async fn run(store: Store, config: Config) {
    let metrics = (!config.metrics_endpoints.is_empty()).then(|| {
        tokio::spawn(metrics::run(
            store.clone(),
            config.cluster.clone(),
            config.metrics_endpoints.clone(),
            config.interval,
        ))
    });
    while store.available() {
        match Kafka::builder(&config.bootstrap)
            .client_id("lakecursor-observer")
            .security(config.security.clone())
            .request_timeout(REQUEST_TIMEOUT)
            .connect_timeout(REQUEST_TIMEOUT)
            .connect()
            .await
        {
            Ok(kafka) => {
                let admin = kafka.admin();
                let materialization = if config.table_topics.is_empty() {
                    None
                } else {
                    Some(tokio::spawn(automq::run(
                        store.clone(),
                        kafka.clone(),
                        config.cluster.clone(),
                        config.table_topics.clone(),
                        config.interval,
                    )))
                };
                while store.available() {
                    if let Err(error) = poll(&store, &config, &admin).await {
                        // Broker errors can contain credentials or internal addresses.
                        eprintln!("Kafka poll for {} failed ({})", config.cluster, error);
                        break;
                    }
                    tokio::time::sleep(config.interval).await;
                }
                if let Some(task) = materialization {
                    task.abort();
                }
                let _ = admin.close().await;
            }
            Err(_) => eprintln!("Kafka connection unavailable for {}", config.cluster),
        }
        tokio::time::sleep(config.interval).await;
    }
    if let Some(task) = metrics {
        task.abort();
    }
}

async fn poll(store: &Store, config: &Config, admin: &AdminClient) -> anyhow::Result<()> {
    let names = admin
        .list_topics(ListTopicsOptions::default().timeout(REQUEST_TIMEOUT))
        .await
        .map_err(|_| anyhow::anyhow!("topic listing unavailable"))?;
    let names = names
        .into_iter()
        .filter(|n| config.topics.is_empty() || config.topics.contains(n))
        .collect::<Vec<_>>();
    if names.is_empty() {
        return Ok(());
    }
    let descriptions = admin
        .describe_topics(
            &names,
            DescribeTopicsOptions::default().timeout(REQUEST_TIMEOUT),
        )
        .await
        .map_err(|_| anyhow::anyhow!("topic metadata unavailable"))?;
    let mut topics = BTreeMap::new();
    let mut partitions = Vec::new();
    for (name, description) in descriptions {
        let Ok(description) = description else {
            continue;
        };
        if description.is_internal
            || description.partitions.is_empty()
            || description.partitions.len() > 4096
        {
            continue;
        }
        let topic_id = description
            .topic_id
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        let mut sample = KafkaOffsets {
            topic: name.clone(),
            topic_id,
            poll_interval_seconds: config.interval.as_secs() as u32,
            ..Default::default()
        };
        for part in description.partitions {
            partitions.push(TopicPartition::new(&name, part.partition));
            sample.partitions.push(KafkaPartition {
                partition: part.partition,
                ..Default::default()
            });
        }
        topics.insert(name, sample);
    }
    let opts = ListOffsetsOptions::default().timeout(REQUEST_TIMEOUT);
    let (earliest, latest) = tokio::join!(
        admin.list_offsets(
            partitions
                .iter()
                .cloned()
                .map(|p| (p, OffsetSpec::Earliest)),
            opts.clone()
        ),
        admin.list_offsets(
            partitions.iter().cloned().map(|p| (p, OffsetSpec::Latest)),
            opts
        )
    );
    let earliest = earliest.map_err(|_| anyhow::anyhow!("earliest offsets unavailable"))?;
    let latest = latest.map_err(|_| anyhow::anyhow!("end offsets unavailable"))?;
    for sample in topics.values_mut() {
        for p in &mut sample.partitions {
            let key = TopicPartition::new(&sample.topic, p.partition);
            p.earliest = earliest
                .get(&key)
                .and_then(|r| r.as_ref().ok())
                .map(|o| o.offset)
                .filter(|n| *n >= 0);
            p.end = latest
                .get(&key)
                .and_then(|r| r.as_ref().ok())
                .map(|o| o.offset)
                .filter(|n| *n >= 0);
            if p.earliest.zip(p.end).is_some_and(|(a, b)| a > b) {
                p.earliest = None;
                p.end = None;
            }
        }
        report(store, config, "", sample.clone()).await;
    }

    let ids = if config.groups.is_empty() {
        list_groups(admin).await?
    } else {
        config.groups.clone()
    };
    let descriptions = admin
        .describe_consumer_groups(
            &ids,
            DescribeConsumerGroupsOptions::default().timeout(REQUEST_TIMEOUT),
        )
        .await
        .map_err(|_| anyhow::anyhow!("group descriptions unavailable"))?;
    for group in ids {
        let Some(Ok(description)) = descriptions.get(&group) else {
            continue;
        };
        if matches!(
            description.group_type,
            GroupType::Share | GroupType::Unknown(_)
        ) {
            continue;
        }
        let offsets = admin
            .list_consumer_group_offsets(
                &group,
                ListConsumerGroupOffsetsOptions::default()
                    .require_stable(true)
                    .timeout(REQUEST_TIMEOUT),
            )
            .await;
        let Ok(offsets) = offsets else {
            continue;
        };
        let mut members = HashMap::new();
        for member in &description.members {
            if let Some(assignment) = &member.assignment {
                for topic in assignment {
                    for partition in &topic.partitions {
                        members.insert(
                            TopicPartition::new(&topic.topic_name, *partition),
                            (&member.member_id, &member.client_id),
                        );
                    }
                }
            }
        }
        // Include assigned but uncommitted partitions, as well as commits from inactive members.
        // An absent/failed offset is unknown, never zero.
        let interest = offsets
            .keys()
            .chain(members.keys())
            .map(|p| p.topic.as_str())
            .collect::<BTreeSet<_>>();
        for name in interest {
            let Some(topic) = topics.get(name) else {
                continue;
            };
            let parts = topic
                .partitions
                .iter()
                .filter_map(|p| {
                    let key = TopicPartition::new(name, p.partition);
                    if !offsets.contains_key(&key) && !members.contains_key(&key) {
                        return None;
                    }
                    let mut p = p.clone();
                    p.committed = offsets
                        .get(&key)
                        .and_then(|r| r.as_ref().ok())
                        .and_then(|o| o.offset)
                        .filter(|n| *n >= 0);
                    if let Some((member, client)) = members.get(&key) {
                        p.member_id = member.to_string();
                        p.client_id = client.to_string();
                    }
                    Some(p)
                })
                .collect::<Vec<_>>();
            if parts.is_empty() {
                continue;
            }
            report(
                store,
                config,
                &group,
                KafkaOffsets {
                    topic: topic.topic.clone(),
                    topic_id: topic.topic_id.clone(),
                    group_state: description.state.clone(),
                    member_count: u32::try_from(description.members.len()).ok(),
                    poll_interval_seconds: config.interval.as_secs() as u32,
                    partitions: parts,
                },
            )
            .await;
        }
    }
    Ok(())
}

async fn list_groups(admin: &AdminClient) -> anyhow::Result<BTreeSet<String>> {
    let groups = admin
        .list_consumer_groups(ListConsumerGroupsOptions::default().timeout(REQUEST_TIMEOUT))
        .await
        .map_err(|_| anyhow::anyhow!("consumer group listing unavailable"))?;
    let mut ids = BTreeSet::new();
    for broker in groups.into_values() {
        let Ok(groups) = broker else {
            continue;
        };
        for group in groups {
            if matches!(
                group.group_type,
                Some(GroupType::Share | GroupType::Unknown(_))
            ) {
                continue;
            }
            if group.protocol_type.is_empty() || group.protocol_type == "consumer" {
                ids.insert(group.group_id);
            }
        }
    }
    Ok(ids)
}

async fn report(store: &Store, config: &Config, group: &str, sample: KafkaOffsets) {
    let event = Event {
        event_id: format!("{:032x}", rand::random::<u128>()),
        kind: if group.is_empty() {
            KAFKA_TOPIC
        } else {
            KAFKA_GROUP
        }
        .into(),
        dataset: format!("kafka:{}", sample.topic),
        reference: config.cluster.clone(),
        format: "Kafka".into(),
        engine: "Kafka".into(),
        consumer: group.into(),
        timestamp_ms: Some(Utc::now().timestamp_millis()),
        kafka_offsets: Some(sample),
        ..Default::default()
    };
    if store.report(event).await.is_err() {
        eprintln!("Kafka sample could not be retained for {}", config.cluster);
    }
}
