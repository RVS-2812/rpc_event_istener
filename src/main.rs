use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::str::FromStr;
use std::collections::HashMap;
use alloy::{
    rpc::types::{BlockNumberOrTag, Filter},
    primitives::{
        Address, B256,
    }, providers::{ProviderBuilder, WsConnect, Provider, fillers},
    dyn_abi::EventExt,
    json_abi::Event,
};
use tokio::select;
use tokio_stream::StreamExt;
use std::env;
// const PORT:&str = "127.0.0.1:8080";

async fn process_tcp(mut stream : TcpStream, provider: Arc<fillers::FillProvider<fillers::JoinFill<alloy::providers::Identity, fillers::JoinFill<fillers::GasFiller, fillers::JoinFill<fillers::BlobGasFiller, fillers::JoinFill<fillers::NonceFiller, fillers::ChainIdFiller>>>>, alloy::providers::RootProvider>>)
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
        let event = "event ".to_string() + String::from_utf8_lossy(received).trim();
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
    let mut sub_stream = sub.into_stream();

     loop {
        select!{
            loggy = sub_stream.next() => {
                if let Some(log) = loggy {
                    if let Some(topic0) = log.topic0() {
                        if let Some(event) = events_by_topic.get(topic0) {
                            match event.decode_log(log.data()) {
                                Ok(decoded) => {
                                    let res = format!(
                                        "Contract name:{contract_name}, address: {contract_addr}\n{} | indexed: {:?} | body: {:?}\n",
                                        event.name, decoded.indexed, decoded.body
                                    );
                                    println!("{res}");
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
                        stream.write_all("To quit press Ctrl+C".as_bytes()).await?;
                    }
                }

            }
            
        }
    }


}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let port = env::var("PORT").unwrap_or_else(|_| "127.0.0.1:8080".to_string());
    let ws = env::var("WS_ANVIL").unwrap_or_else(|_| "127.0.0.1:8545".to_string());
    println!("{}",&ws);
    let listener = TcpListener::bind(&port).await?;

    println!("connected to {port}");

    
    let ws = WsConnect::new(format!("ws://{ws}"));
    let provider = ProviderBuilder::new().connect_ws(ws).await?;
    let atomic_provider = Arc::new(provider);

        loop {
            let (stream, addr) = listener.accept().await.unwrap();

            let provider = Arc::clone(&atomic_provider); 
            println!("Connection formed with: {}", addr);

            tokio::spawn(async move {

                if let Err(e) = process_tcp(stream, provider).await {
                    eprintln!("Error handling {} : {}", addr, e);
                    }

                });
            }
        
    
}
