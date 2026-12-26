use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};



// const PORT:&str = "127.0.0.1:8080";

async fn process_tcp(stream : TcpStream) -> Result<(), Box<dyn std::error::Error>>{
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;

    println!("connected to 127.0.0.1:8080");

        loop {
            let (stream, addr) = listener.accept().await.unwrap();


            println!("Connection formed with: {}", addr);

            tokio::spawn(async move {
                if let Err(e) = process_tcp(stream).await {
                    eprintln!("Error handling {} : {}", addr, e);
                    }
                });
            }
        
    
}
