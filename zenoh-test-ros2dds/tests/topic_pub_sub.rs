//
// Copyright (c) 2024 ZettaScale Technology
//
// This program and the accompanying materials are made available under the
// terms of the Eclipse Public License 2.0 which is available at
// http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
// which is available at https://www.apache.org/licenses/LICENSE-2.0.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
// Contributors:
//   ZettaScale Zenoh Team, <zenoh@zettascale.tech>
//

pub mod common;

use std::{
    io::Write,
    process::{Command, Stdio},
    sync::mpsc::channel,
    time::Duration,
};

use futures::StreamExt;
use r2r::{self, QosProfile};

// The test topic
const TEST_TOPIC: &str = "test_topic";
const TEST_TOPIC1: &str = "test_topic_removing";
// The test TEST_PAYLOAD
const TEST_PAYLOAD: &str = "Hello World";
const NEXT_PAYLOAD: &str = "Next Payload";
const LAST_PAYLOAD: &str = "Last Payload";
static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test(flavor = "multi_thread")]
async fn test_zenoh_pub_ros_sub() {
    let _guard = TEST_LOCK.lock().await;
    common::init_env();
    let (tx, rx) = channel();

    // Create zenoh-bridge-ros2dds
    tokio::spawn(common::create_bridge());

    // ROS subscriber
    let ctx = r2r::Context::create().unwrap();
    let mut node = r2r::Node::create(ctx, "ros_sub", "").unwrap();
    let subscriber = node
        .subscribe::<r2r::std_msgs::msg::String>(&format!("/{}", TEST_TOPIC), QosProfile::default())
        .unwrap();

    // Zenoh publisher
    let session = zenoh::open(zenoh::Config::default()).await.unwrap();
    let publisher = session.declare_publisher(TEST_TOPIC).await.unwrap();

    // Wait for the environment to be ready
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Publish Zenoh message
    let buf = cdr::serialize::<_, _, cdr::CdrLe>(TEST_PAYLOAD, cdr::size::Infinite).unwrap();
    publisher.put(buf).await.unwrap();

    // Check ROS subscriber will receive the data
    tokio::spawn(async move {
        subscriber
            .for_each(|msg| {
                tx.send(msg.data).unwrap();
                futures::future::ready(())
            })
            .await
    });
    node.spin_once(std::time::Duration::from_millis(100));
    let data = rx
        .recv_timeout(common::DEFAULT_TIMEOUT)
        .expect("Receiver timeout");
    assert_eq!(data, TEST_PAYLOAD);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ros_pub_zenoh_sub() {
    let _guard = TEST_LOCK.lock().await;
    common::init_env();
    // Create zenoh-bridge-ros2dds
    tokio::spawn(common::create_bridge());

    // Zenoh subscriber
    let session = zenoh::open(zenoh::Config::default()).await.unwrap();
    let subscriber = session.declare_subscriber(TEST_TOPIC).await.unwrap();

    // ROS publisher
    let ctx = r2r::Context::create().unwrap();
    let mut node = r2r::Node::create(ctx, "ros_pub", "").unwrap();
    let publisher = node
        .create_publisher(&format!("/{}", TEST_TOPIC), QosProfile::default())
        .unwrap();
    let msg = r2r::std_msgs::msg::String {
        data: TEST_PAYLOAD.into(),
    };

    // Wait for the environment to be ready
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Publish ROS message
    publisher.publish(&msg).unwrap();

    // Check Zenoh subscriber will receive the data
    tokio::time::timeout(common::DEFAULT_TIMEOUT, async {
        let sample = subscriber.recv_async().await.unwrap();
        let result: Result<String, _> =
            cdr::deserialize_from(sample.payload().reader(), cdr::size::Infinite);
        let recv_data = result.expect("Fail to receive data");
        assert_eq!(recv_data, TEST_PAYLOAD);
    })
    .await
    .expect("Timeout: Zenoh subscriber didn't receive any ROS message.");
}

async fn admin_snapshot(
    session: &zenoh::Session,
    selector: &str,
) -> Vec<(String, serde_json::Value)> {
    let replies = session
        .get(selector)
        .timeout(Duration::from_secs(2))
        .await
        .unwrap();

    let mut entries = Vec::new();
    while let Ok(reply) = replies.recv_async().await {
        let sample = reply.result().unwrap();
        let value = serde_json::from_reader(sample.payload().reader()).unwrap();
        entries.push((sample.key_expr().to_string(), value));
    }
    entries
}

#[tokio::test(flavor = "multi_thread")]
async fn test_removing_old_node_preserves_same_named_replacement() {
    let _guard = TEST_LOCK.lock().await;
    common::init_env();
    tokio::spawn(common::create_bridge());
    // Zenoh subscriber
    let session = zenoh::open(zenoh::Config::default()).await.unwrap();
    let subscriber = session.declare_subscriber(TEST_TOPIC1).await.unwrap();

    // Publish ROS message
    let mut old = Command::new(env!("CARGO_BIN_EXE_test_publisher"))
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    writeln!(old.stdin.as_mut().unwrap(), "publish {TEST_PAYLOAD}").unwrap();

    // Check Zenoh subscriber will receive the data first time
    tokio::time::timeout(common::DEFAULT_TIMEOUT, async {
        let sample = subscriber.recv_async().await.unwrap();
        let result: Result<String, _> =
            cdr::deserialize_from(sample.payload().reader(), cdr::size::Infinite);
        let recv_data = result.expect("Fail to receive data");
        assert_eq!(recv_data, TEST_PAYLOAD);
    })
    .await
    .expect("Timeout: Zenoh subscriber didn't receive any ROS message.");
    eprintln!("old sample received.");

    let old_node_key = admin_snapshot(&session, "@/*/ros2/node/**")
        .await
        .into_iter()
        .map(|(key, _)| key)
        .find(|key| key.ends_with("/ros_pub"))
        .expect("bridge did not discover the old ROS node");
    eprintln!("old key: {old_node_key}");

    // Create new ROS node and same name publisher
    let mut new = Command::new(env!("CARGO_BIN_EXE_test_publisher"))
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;

    writeln!(new.stdin.as_mut().unwrap(), "publish {NEXT_PAYLOAD}").unwrap();

    // Check Zenoh subscriber will receive the data from same name new publisher
    tokio::time::timeout(common::DEFAULT_TIMEOUT, async {
        let sample = subscriber.recv_async().await.unwrap();
        let result: Result<String, _> =
            cdr::deserialize_from(sample.payload().reader(), cdr::size::Infinite);
        let recv_data = result.expect("Fail to receive data");
        assert_eq!(recv_data, NEXT_PAYLOAD);
    })
    .await
    .expect("Timeout: Zenoh subscriber didn't receive any ROS message.");
    eprintln!("new sample received.");

    let new_node_key = tokio::time::timeout(common::DEFAULT_TIMEOUT, async {
        loop {
            let nodes = admin_snapshot(&session, "@/*/ros2/node/**").await;
            if let Some((key, _)) = nodes
                .into_iter()
                .find(|(key, _)| key.ends_with("/ros_pub") && key != &old_node_key)
            {
                break key;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("bridge did not discover the replacement ROS node");
    eprintln!("new key: {new_node_key}");

    let new_node_id = new_node_key
        .split_once("/node/")
        .expect("unexpected admin node key")
        .1
        .to_string();

    // Close old ROS node
    writeln!(old.stdin.as_mut().unwrap(), "quit").unwrap();
    drop(old.stdin.take());
    tokio::time::sleep(Duration::from_secs(1)).await;

    let mut attempts = 0;
    tokio::time::timeout(common::DEFAULT_TIMEOUT, async {
        loop {
            let nodes = admin_snapshot(&session, "@/*/ros2/node/**").await;
            let old_gone = nodes.iter().all(|(key, _)| key != &old_node_key);
            let new_present = nodes.iter().any(|(key, _)| key == &new_node_key);

            let routes =
                admin_snapshot(&session, "@/*/ros2/route/topic/pub/test_topic_removing").await;

            let removal_processed = routes.is_empty()
                || routes.iter().any(|(_, route)| {
                    route["local_nodes"].as_array().is_some_and(|local_nodes| {
                        local_nodes.is_empty()
                            || (local_nodes.len() == 1
                                && local_nodes[0].as_str() == Some(new_node_id.as_str()))
                    })
                });

            if attempts % 10 == 0 {
                eprintln!(
                    "child={:?}, old_gone={old_gone}, new_present={new_present}, routes={routes:?}",
                    old.try_wait().unwrap()
                );
            }

            attempts += 1;
            if old_gone && new_present && removal_processed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("bridge did not finish removing the old ROS node");

    let routes = admin_snapshot(&session, "@/*/ros2/route/topic/pub/test_topic_removing").await;
    assert_eq!(routes.len(), 1, "replacement route missing: {routes:?}");
    assert_eq!(
        routes[0].1["local_nodes"],
        serde_json::json!([new_node_id]),
        "replacement route has incorrect local nodes: {routes:?}"
    );

    // new publisher publish msg twice
    writeln!(new.stdin.as_mut().unwrap(), "publish {LAST_PAYLOAD}").unwrap();

    // Check Zenoh subscriber will receive the data from same name new publisher
    tokio::time::timeout(common::DEFAULT_TIMEOUT, async {
        let sample = subscriber.recv_async().await.unwrap();
        let result: Result<String, _> =
            cdr::deserialize_from(sample.payload().reader(), cdr::size::Infinite);
        let recv_data = result.expect("Fail to receive data");
        assert_eq!(recv_data, LAST_PAYLOAD);
    })
    .await
    .expect("Timeout: Zenoh subscriber didn't receive any ROS message.");
}
