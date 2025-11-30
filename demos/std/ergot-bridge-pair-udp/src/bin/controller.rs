use ergot::{
    endpoint,
    toolkits::tokio_udp::{
        EdgeStack, new_controller_stack, new_std_queue, register_edge_interface,
    },
    topic,
    well_known::DeviceInfo,
    Address,
};
use log::{debug, info, warn};
use postcard_schema::Schema;
use serde::{Deserialize, Serialize};
use tokio::{net::UdpSocket, select, time, time::sleep};

use ergot::interface_manager::profiles::direct_edge::tokio_udp::InterfaceKind;
use std::collections::HashSet;
use std::convert::TryInto;
use std::{io, pin::pin, time::Duration};
use tokio::time::interval;

topic!(YeetTopic, u64, "topic/yeet");

// Define the calculator endpoint: Request is AddRequest, Response is i32
#[derive(Serialize, Deserialize, Schema, Debug, Clone)]
pub struct AddRequest {
    pub a: i32,
    pub b: i32,
}

endpoint!(CalculatorEndpoint, AddRequest, i32, "calc/add");

#[tokio::main]
async fn main() -> io::Result<()> {
    let queue = new_std_queue(4096);
    let stack: EdgeStack = new_controller_stack(&queue, 1024);

    env_logger::init();

    let udp_socket = UdpSocket::bind("127.0.0.1:8000").await.unwrap();
    let remote_addr = "127.0.0.1:8001";

    udp_socket.connect(remote_addr).await?;

    let port = udp_socket.local_addr().unwrap().port();

    tokio::task::spawn(basic_services(stack.clone(), port));
    tokio::task::spawn(yeeter(stack.clone()));
    tokio::task::spawn(yeet_listener(stack.clone(), 0));
    tokio::task::spawn(calculator_client(stack.clone()));

    register_edge_interface(&stack, udp_socket, &queue, InterfaceKind::Controller)
        .await
        .unwrap();

    loop {
        println!("Waiting for messages...");
        sleep(Duration::from_secs(1)).await;
    }
}

async fn basic_services(stack: EdgeStack, port: u16) {
    let info = DeviceInfo {
        name: Some("Ergot client".try_into().unwrap()),
        description: Some("An Ergot Client Device".try_into().unwrap()),
        unique_id: port.into(),
    };
    let do_pings = stack.services().ping_handler::<4>();
    let do_info = stack.services().device_info_handler::<4>(&info);
    // custom service for doing discovery on a set interval, in parallel
    let disco_req = tokio::spawn(do_discovery(stack.clone()));
    // forward log messages to the log crate output
    let log_handler = stack.services().log_handler(16);

    select! {
        _ = do_pings => {}
        _ = do_info => {}
        _ = disco_req => {},
        _ = log_handler => {},
    }
}

async fn do_discovery(stack: EdgeStack) {
    let mut max = 16;
    let mut seen = HashSet::new();
    let mut ticker = interval(Duration::from_millis(5000));
    loop {
        ticker.tick().await;
        let new_seen = stack
            .discovery()
            .discover(max, Duration::from_millis(2500))
            .await;
        max = max.max(seen.len() * 2);
        let new_seen = HashSet::from_iter(new_seen);
        let added = new_seen.difference(&seen);
        for add in added {
            info!("Added:   {:?}", add);
        }
        let removed = seen.difference(&new_seen);
        for rem in removed {
            info!("Removed: {:?}", rem);
        }
        seen = new_seen;

        ticker.tick().await;
    }
}

async fn yeeter(stack: EdgeStack) {
    let mut ctr = 0;
    tokio::time::sleep(Duration::from_secs(1)).await;
    loop {
        tokio::time::sleep(Duration::from_secs(5)).await;
        info!("Sending broadcast message from controller");
        println!("📤 Controller sending YeetTopic: counter = {}", ctr);
        stack.topics().broadcast::<YeetTopic>(&ctr, None).unwrap();
        ctr += 1;
    }
}

async fn yeet_listener(stack: EdgeStack, id: u8) {
    let subber = stack.topics().heap_bounded_receiver::<YeetTopic>(64, None);
    let subber = pin!(subber);
    let mut hdl = subber.subscribe();

    let mut packets_this_interval = 0;
    let interval = Duration::from_secs(1);
    let mut ticker = time::interval(interval);
    loop {
        select! {
            _ = ticker.tick() => {
                info!("packet rate: {}/{:?}", packets_this_interval, interval);
                packets_this_interval = 0;
            }
            msg = hdl.recv() => {
                packets_this_interval += 1;
                debug!("{}: Listener id:{} got {}", msg.hdr, id, msg.t);
                println!("📨 Received YeetTopic message: counter = {}", msg.t);
            }
        }
    }
}

async fn calculator_client(stack: EdgeStack) {
    // Wait for services to start
    tokio::time::sleep(Duration::from_secs(3)).await;

    // Create a client that will auto-discover the endpoint by name
    let client = stack.endpoints().client::<CalculatorEndpoint>(
        Address::unknown(),  // Auto-discover
        Some("calc")         // Match the server's registered name
    );

    let mut counter = 1;
    loop {
        tokio::time::sleep(Duration::from_secs(7)).await;

        let request = AddRequest {
            a: counter * 10,
            b: counter * 5,
        };

        info!("Sending calculator request: {} + {}", request.a, request.b);
        println!("➡️  Sending request: {} + {}", request.a, request.b);

        // Client handles discovery and routing automatically
        match tokio::time::timeout(
            Duration::from_secs(3),
            client.request(&request)
        ).await {
            Ok(Ok(response)) => {
                info!("Got response: {}", response);
                println!("⬅️  Got response: {}", response);
            }
            Ok(Err(e)) => {
                warn!("Request failed: {:?}", e);
                println!("❌ Request failed: {:?}", e);
            }
            Err(_) => {
                warn!("Request timeout");
                println!("❌ Request timeout after 3s");
            }
        }

        counter += 1;
    }
}
