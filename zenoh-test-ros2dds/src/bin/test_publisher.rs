use std::io::{self, BufRead};

use r2r::QosProfile;
const TEST_TOPIC: &str = "test_topic_removing";

#[tokio::main]
async fn main() {
    let ctx = r2r::Context::create().unwrap();
    let default_payload = "Hello_world";
    let mut node = r2r::Node::create(ctx, "ros_pub", "").unwrap();
    let publisher = node
        .create_publisher::<r2r::std_msgs::msg::String>(
            &format!("/{}", TEST_TOPIC),
            QosProfile::default(),
        )
        .unwrap();

    for line in io::stdin().lock().lines() {
        let line = line.unwrap();
        if line == "quit" {
            break;
        }

        let payload = if line == "publish" {
            default_payload
        } else if let Some(payload) = line.strip_prefix("publish ") {
            payload
        } else {
            panic!("expected 'publish', 'publish <payload>', or 'quit'");
        };

        publisher
            .publish(&r2r::std_msgs::msg::String {
                data: payload.to_owned(),
            })
            .unwrap();
    }

    node.destroy_publisher(publisher);
}
