use tokio::net::TcpListener;
use std::sync::Arc;
use alloy::providers::{ProviderBuilder, WsConnect};
use std::env;
use rpc_listener::handler;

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

                if let Err(e) = handler::process_tcp(stream, provider).await {
                    eprintln!("Error handling {} : {}", addr, e);
                    }

                });
            }
        
    
}
