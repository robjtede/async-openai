use std::{hint::black_box, sync::Arc};

use async_openai::{
    config::OpenAIConfig, error::OpenAIError, middleware::HttpRequestFactory, Client,
};
use bytes::Bytes;
use futures::{stream, Stream, StreamExt};
use tower::service_fn;

fn main() {
    divan::main();
}

fn fixture(frame: &str, chunk: usize) -> Client<OpenAIConfig> {
    // Zero supplies one complete data event per body chunk.
    let width = if chunk == 0 { frame.len() } else { chunk };
    let wire = Bytes::from(
        frame.repeat(512) + "event: keepalive\ndata: ignored\n\ndata: [DONE]\n\ndata: invalid\n\n",
    );
    let parts: Arc<[Bytes]> = (0..wire.len())
        .step_by(width)
        .map(|i| wire.slice(i..wire.len().min(i + width)))
        .collect();

    let service = service_fn(move |factory: HttpRequestFactory| {
        let parts = parts.clone();
        async move {
            let _request = factory.build().await?;
            let chunks = (0..parts.len()).map(move |i| Ok::<_, std::io::Error>(parts[i].clone()));
            let body = reqwest::Body::wrap_stream(stream::iter(chunks));
            Ok::<reqwest::Response, OpenAIError>(http::Response::new(body).into())
        }
    });

    Client::with_config(OpenAIConfig::new().with_api_key("benchmark")).with_http_service(service)
}

async fn consume<T>(mut events: impl Stream<Item = Result<T, OpenAIError>> + Unpin) {
    let mut count = 0;
    while let Some(value) = events.next().await {
        black_box(value.unwrap());
        count += 1;
    }
    assert_eq!(count, 512);
}

#[divan::bench(args = [32, 0, 8192])]
fn chat(b: divan::Bencher, chunk: usize) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let client = fixture(
        concat!(
            "data: ",
            r#"{"id":"chatcmpl-123","object":"chat.completion.chunk","created":1700000000,"model":"gpt-4o","choices":[{"index":0,"delta":{"content":" hello"},"finish_reason":null}]}"#,
            "\n\n",
        ),
        chunk,
    );

    b.bench_local(|| {
        rt.block_on(async {
            let events = client
                .chat()
                .create_stream(Default::default())
                .await
                .unwrap();
            consume(events).await;
        })
    });
}

#[divan::bench(args = [32, 0, 8192])]
fn responses(b: divan::Bencher, chunk: usize) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let client = fixture(
        concat!(
            "event: response.output_text.delta\ndata: ",
            r#"{"type":"response.output_text.delta","sequence_number":5,"item_id":"msg_123","output_index":0,"content_index":0,"delta":" hello"}"#,
            "\n\n",
        ),
        chunk,
    );

    b.bench_local(|| {
        rt.block_on(async {
            let events = client
                .responses()
                .create_stream(Default::default())
                .await
                .unwrap();
            consume(events).await;
        })
    });
}
