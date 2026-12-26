use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};



// const PORT:&str = "127.0.0.1:8080";

async fn process_tcp(mut stream : TcpStream) -> Result<(), Box<dyn std::error::Error>>{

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
