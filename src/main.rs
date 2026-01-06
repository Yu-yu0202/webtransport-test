use wtransport::{Endpoint, Identity, ServerConfig, endpoint::IncomingSession, SendStream, RecvStream};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = ServerConfig::builder()
        .with_bind_default(4433)
        .with_identity(Identity::load_pemfiles("cert.pem", "key.pem").await?)
        .build();

    let server = Endpoint::server(config)?;

    println!("Server listening on https://localhost:4433");

    loop {
        let session: IncomingSession = server.accept().await;
        let connection = session.await?.accept().await?;
        println!("New connection established");
        
        let conn = connection.clone();
        tokio::spawn(async move {
            loop {
                let bi_stream = conn.accept_bi().await;
                println!("New bidirectional stream accepted");
                if let Err(e) = bi_stream {
                    println!("Error accepting bidirectional stream: {}", e);
                    break;
                }
                let (send_stream, recv_stream) = bi_stream.unwrap();
                tokio::spawn(handle_bi(send_stream, recv_stream));
            }     
        });

        let conn = connection.clone();
        tokio::spawn(async move {
            loop {
                let uni_stream = conn.accept_uni().await;
                println!("New unidirectional stream accepted");
                if let Err(e) = uni_stream {
                    println!("Error accepting unidirectional stream: {}", e);
                    break;
                }
                let recv_stream = uni_stream.unwrap();
                tokio::spawn(handle_uni(recv_stream));
            }
        });
    }
}

async fn handle_bi(mut send_stream: SendStream, mut recv_stream: RecvStream) -> anyhow::Result<()> {
    println!("bi stream accepted, waiting for data...");
    let mut buf = vec![0; 1024];
    loop {
        println!("calling read()");
        let n = recv_stream.read(&mut buf).await;
        println!("read returned: {:?}", n);
        if let Err(e) = n {
            println!("Error reading from bidirectional stream: {}", e);
            break;
        }
        if let Ok(Some(size)) = n {
            send_stream.write_all(&buf[..size]).await?;
            println!("Echoed back: {}", String::from_utf8_lossy(&buf[..size]));
        } else {
            println!("Bidirectional stream closed by client");
            break;
        }
    }

    Ok(())
}

async fn handle_uni(mut uni_stream: RecvStream) -> anyhow::Result<()> {
    let mut buf = vec![0; 1024];
    loop {
        let n = uni_stream.read(&mut buf).await;
        if let Err(e) = n {
            println!("Error reading from unidirectional stream: {}", e);
            break;
        }
        if let Ok(Some(size)) = n {
            println!("Received on unidirectional stream: {}", String::from_utf8_lossy(&buf[..size]));
        } else {
            println!("Unidirectional stream closed by client");
            break;
        }
    }

    Ok(())
}