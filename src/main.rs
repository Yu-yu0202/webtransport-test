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
        /* 新規接続が来るまで待機(await) */
        let session: IncomingSession = server.accept().await;
        let connection = session.await?.accept().await?; 
        /* ^ session.await? でQUIC 確立を待機、accept().await? でWebTransport セッション確立を待機 */

        println!("New connection established");
        
        /* 双方向ストリーム(bidirectional) を捌く */
        let conn = connection.clone();
        tokio::spawn(async move {
            loop {
                /* 双方向ストリームの確立を待機(await) */
                let bi_stream = conn.accept_bi().await;
                println!("New bidirectional stream accepted");

                if let Err(e) = bi_stream {
                    println!("Error accepting bidirectional stream: {}", e);
                    break;
                }
                /* 確立できたら、送信側と受信側をhandle_biに渡して再度待機 */
                let (send_stream, recv_stream) = bi_stream.unwrap();
                tokio::spawn(handle_bi(send_stream, recv_stream));
            }     
        });

        /* 単方向ストリーム(unidirectional) を捌く */
        let conn = connection.clone();
        tokio::spawn(async move {
            loop {
                /* 単方向ストリームの確立を待機(await) */
                let uni_stream = conn.accept_uni().await;
                println!("New unidirectional stream accepted");

                if let Err(e) = uni_stream {
                    println!("Error accepting unidirectional stream: {}", e);
                    break;
                }
                /* 確立できたら、受信側をhandle_uniに渡して再度待機 */
                let recv_stream = uni_stream.unwrap();
                tokio::spawn(handle_uni(recv_stream));
            }
        });
    }
}

/* 双方向ストリームを処理する関数 */
async fn handle_bi(mut send_stream: SendStream, mut recv_stream: RecvStream) -> anyhow::Result<()> {
    println!("bi stream accepted, waiting for data...");
    /* ブラウザからUint8Arrayが飛んでくる */
    let mut buf = vec![0; 1024];

    loop {
        /* データの受信を待機(await) */
        println!("calling read()");
        let n = recv_stream.read(&mut buf).await;
        println!("read returned: {:?}", n);

        if let Err(e) = n {
            println!("Error reading from bidirectional stream: {}", e);
            break;
        }

        if let Ok(Some(size)) = n {
            /* write_allで受信したデータをそのまま送り返す */
            send_stream.write_all(&buf[..size]).await?;
            /* ログに表示(UTF-8前提) */
            println!("Echoed back: {}", String::from_utf8_lossy(&buf[..size]));
        } else {
            /* FIN(終了) した場合は size が None になる */
            println!("Bidirectional stream closed by client");
            break;
        }
    }

    Ok(())
}

/* 単方向ストリームを処理する関数 */
async fn handle_uni(mut uni_stream: RecvStream) -> anyhow::Result<()> {
    println!("uni stream accepted, waiting for data...");
    /* ブラウザからUint8Arrayが飛んでくる */
    let mut buf = vec![0; 1024];

    loop {
        /* データの受信を待機(await) */
        println!("calling read()");
        let n = uni_stream.read(&mut buf).await;
        println!("read returned: {:?}", n);

        if let Err(e) = n {
            println!("Error reading from unidirectional stream: {}", e);
            break;
        }

        if let Ok(Some(size)) = n {
            /* 単方向なので送り返せない //
            // ログに表示(UTF-8前提) */
            println!("Received on unidirectional stream: {}", String::from_utf8_lossy(&buf[..size]));
        } else {
            /* FIN(終了) した場合は size が None になる */
            println!("Unidirectional stream closed by client");
            break;
        }
    }

    Ok(())
}