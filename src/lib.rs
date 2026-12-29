use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use std::sync::Arc;
use std::str::FromStr;
use std::collections::HashMap;
use alloy::{
    rpc::types::{BlockNumberOrTag, Filter},
    primitives::{
        Address, B256,
    }, providers::{Provider, fillers},
    dyn_abi::EventExt,
    json_abi::Event,
};
use tokio::select;
use tokio_stream::StreamExt;
use alloy::pubsub::SubscriptionStream;



pub mod handler {

use super::*;
    pub async fn process_tcp(mut stream : TcpStream, provider: Arc<fillers::FillProvider<fillers::JoinFill<alloy::providers::Identity, fillers::JoinFill<fillers::GasFiller, fillers::JoinFill<fillers::BlobGasFiller, fillers::JoinFill<fillers::NonceFiller, fillers::ChainIdFiller>>>>, alloy::providers::RootProvider>>)
 -> Result<(), Box<dyn std::error::Error>>{

    let mut buf = [0u8; 1024];

    stream.write_all("Enter contract address: ".as_bytes()).await?;
    let bytes_read = stream.read(&mut buf).await?;

    // accuiqure Contract Address
    let contract_addr = String::from_utf8_lossy(&buf[..bytes_read]).trim().to_string();


    stream.write_all("Enter contract name: ".as_bytes()).await?;
    let bytes_read = stream.read(&mut buf).await?;

    // accuiqure Cotract name (Optional)
    let contract_name = String::from_utf8_lossy(&buf[..bytes_read]).trim().to_string();

    stream.write_all("No. of events to listen to: ".as_bytes()).await?;
    let bytes_read = stream.read(&mut buf).await?;

    // No. events they want to listen to
    let n: usize = String::from_utf8_lossy(&buf[..bytes_read]).trim().parse().unwrap();   

    let mut events = Vec::new();

    for i in 0..n {
        stream.write_all(format!("Enter event {i}: ").as_bytes()).await?;

        let bytes_read = stream.read(&mut buf).await?;

        if bytes_read == 0 {
            println!("Connection lost from: {}", stream.peer_addr()?);
            return Ok(());
        }

        let received = &buf[..bytes_read];
        let event = "event ".to_string() + (String::from_utf8_lossy(received).trim());
        println!("Received: {}", &event);
        events.push(event);
    }

    let events_by_topic: HashMap<B256, Event> = events
    .iter()
    .map(|sig| {
        let event = Event::parse(sig).expect("invalid event signature");
        (event.selector(), event)
    })
    .collect();

    let selectors: Vec<B256> = events_by_topic.keys().copied().collect();
    let parsed_addr = Address::from_str(&contract_addr);
    if let Err(_) = parsed_addr {
        stream.write_all("Inavlid address".as_bytes()).await?;
        return Ok(());
    }
    let filter = Filter::new()
        .address(parsed_addr.unwrap())
        .event_signature(selectors)
        .from_block(BlockNumberOrTag::Latest);

    let sub = provider.subscribe_logs(&filter).await?;
    let mut sub_stream: SubscriptionStream<alloy::rpc::types::Log> = sub.into_stream();

    handle_connection(sub_stream, events_by_topic, stream, contract_name, contract_addr).await

}

async fn handle_connection(
    mut sub_stream : SubscriptionStream<alloy::rpc::types::Log>,
    events_by_topic: HashMap<B256, Event>,
    mut stream: TcpStream,
    contract_name : String,
    contract_addr: String,
)
    -> Result<(), Box<dyn std::error::Error>>{
        let mut buf = [0u8;1024];
         loop {
        select!{
            loggy = sub_stream.next() => {
                if let Some(log) = loggy {
                    if let Some(topic0) = log.topic0() {
                        if let Some(event) = events_by_topic.get(topic0) {
                            match event.decode_log(log.data()) {
                                Ok(decoded) => {
                                    let res = format!(
                                        "Contract name:{contract_name}, address: {contract_addr}\n{} | indexed: {:?} | body: {:?}\n\n",
                                        event.name, decoded.indexed, decoded.body
                                    );
                                    stream.write_all(res.as_bytes()).await?;
                                }
                                Err(e) => eprintln!("Decode error for {}: {e}", event.name),
                                }
                            }
                        }
                    }
            },
            res = stream.read(&mut buf) =>{
                if let Ok(bytes_read) = res {
                    if bytes_read == 0 {
                        println!("Connection lost from: {}", stream.peer_addr()?);
                        return Ok(());
                    }else{
                        stream.write_all("To quit press Ctrl+C\n".as_bytes()).await?;
                    }
                }

            }
            
        }
    }
}


}