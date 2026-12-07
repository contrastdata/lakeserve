//! Clients for each engine. Each executes one query and reads its whole result.

use std::time::Duration;

use futures::StreamExt;
use lakeserve_spark_connect::spark::connect::plan::OpType;
use lakeserve_spark_connect::spark::connect::relation::RelType;
use lakeserve_spark_connect::spark::connect::spark_connect_service_client::SparkConnectServiceClient;
use lakeserve_spark_connect::spark::connect::{
    ConfigRequest, ExecutePlanRequest, KeyValue, Plan, Relation, Sql, UserContext, config_request,
};
use tonic::transport::{Channel, Endpoint};

pub struct Engine {
    kind: EngineKind,
    request_timeout: Duration,
}

enum EngineKind {
    SparkConnect(Vec<SparkConnection>),
    ClickhouseHttp {
        urls: Vec<String>,
        clients: Vec<reqwest::Client>,
    },
}

pub struct SparkConnection {
    client: SparkConnectServiceClient<Channel>,
    session_id: String,
}

fn bench_user() -> UserContext {
    UserContext {
        user_id: "bench".to_string(),
        user_name: "bench".to_string(),
        extensions: vec![],
    }
}

fn parse_endpoints(endpoints: &str) -> Result<Vec<&str>, Box<dyn std::error::Error>> {
    let endpoints: Vec<_> = endpoints.split(',').map(str::trim).collect();
    if endpoints.iter().any(|endpoint| endpoint.is_empty()) {
        return Err("endpoints must not be empty".into());
    }
    Ok(endpoints)
}

impl Engine {
    /// Connections spread over `endpoints`, which are comma-separated (several coordinators).
    pub async fn spark_connect(
        endpoints: &str,
        connections: usize,
        request_timeout: Duration,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let endpoints = parse_endpoints(endpoints)?;
        let mut pool = Vec::with_capacity(connections);
        for i in 0..connections.max(endpoints.len()) {
            let endpoint = endpoints[i % endpoints.len()];
            let channel = Endpoint::from_shared(endpoint.to_string())?
                .tcp_nodelay(true)
                .http2_adaptive_window(true)
                .connect()
                .await?;
            let mut client =
                SparkConnectServiceClient::new(channel).max_decoding_message_size(128 << 20);
            let session_id = uuid::Uuid::new_v4().to_string();
            let mut request = tonic::Request::new(ConfigRequest {
                session_id: session_id.clone(),
                user_context: Some(bench_user()),
                operation: Some(config_request::Operation {
                    op_type: Some(config_request::operation::OpType::Set(
                        config_request::Set {
                            pairs: vec![KeyValue {
                                key: "lakeserve.reuse.enabled".to_string(),
                                value: Some("false".to_string()),
                            }],
                            silent: Some(false),
                        },
                    )),
                }),
                ..Default::default()
            });
            request.set_timeout(request_timeout);
            client.config(request).await?;
            pool.push(SparkConnection { client, session_id });
        }
        Ok(Self {
            kind: EngineKind::SparkConnect(pool),
            request_timeout,
        })
    }

    pub fn clickhouse_http(
        endpoints: &str,
        connections: usize,
        fresh_connections: bool,
        request_timeout: Duration,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let urls: Vec<String> = parse_endpoints(endpoints)?
            .into_iter()
            .map(str::to_string)
            .collect();
        let idle = if fresh_connections { 0 } else { 1024 };
        let clients = (0..connections.max(urls.len()))
            .map(|_| {
                reqwest::Client::builder()
                    // Measure the engine, not response decompression.
                    .no_gzip()
                    .tcp_nodelay(true)
                    .pool_max_idle_per_host(idle)
                    .build()
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            kind: EngineKind::ClickhouseHttp { urls, clients },
            request_timeout,
        })
    }

    /// Runs `sql` on connection `index % connections` and consumes the whole result.
    pub async fn execute(&self, index: usize, sql: &str) -> Result<(), String> {
        tokio::time::timeout(self.request_timeout, async {
            match &self.kind {
                EngineKind::SparkConnect(pool) => {
                    let connection = &pool[index % pool.len()];
                    let request = ExecutePlanRequest {
                        session_id: connection.session_id.clone(),
                        user_context: Some(bench_user()),
                        plan: Some(Plan {
                            op_type: Some(OpType::Root(Relation {
                                common: None,
                                rel_type: Some(RelType::Sql(Sql {
                                    query: sql.to_string(),
                                    ..Default::default()
                                })),
                            })),
                        }),
                        client_type: Some("lakeserve-bench".to_string()),
                        ..Default::default()
                    };
                    let mut client = connection.client.clone();
                    let mut stream = client
                        .execute_plan(request)
                        .await
                        .map_err(|e| format!("{:?}: {}", e.code(), e.message()))?
                        .into_inner();
                    // The server ends the stream after the last result; `ResultComplete` is sent
                    // only for reattachable executions, so a clean end of stream completes the
                    // query.
                    while let Some(response) = stream.next().await {
                        response.map_err(|e| format!("{:?}: {}", e.code(), e.message()))?;
                    }
                    Ok(())
                }
                EngineKind::ClickhouseHttp { urls, clients } => {
                    let url = &urls[index % urls.len()];
                    let client = &clients[index % clients.len()];
                    let response = client
                        .post(url)
                        .body(sql.to_string())
                        .send()
                        .await
                        .map_err(|e| e.to_string())?;
                    let status = response.status();
                    let body = response.bytes().await.map_err(|e| e.to_string())?;
                    if status.is_success() {
                        Ok(())
                    } else {
                        Err(format!("{status}: {}", String::from_utf8_lossy(&body)))
                    }
                }
            }
        })
        .await
        .map_err(|_| {
            format!(
                "request timed out after {:.3} seconds",
                self.request_timeout.as_secs_f64()
            )
        })?
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn endpoints_are_trimmed_and_empty_entries_rejected() -> Result<(), Box<dyn std::error::Error>>
    {
        assert_eq!(
            parse_endpoints(" http://one:8123/ , http://two:8123/ ")?,
            vec!["http://one:8123/", "http://two:8123/"]
        );
        for endpoints in [
            "",
            " ",
            ",",
            "http://one,",
            ",http://one",
            "http://one, ,http://two",
        ] {
            assert!(parse_endpoints(endpoints).is_err());
        }
        Ok(())
    }

    async fn http_server(
        response: &'static str,
        requests: usize,
        stall: bool,
    ) -> std::io::Result<(String, tokio::task::JoinHandle<std::io::Result<()>>)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/", listener.local_addr()?);
        let task = tokio::spawn(async move {
            for _ in 0..requests {
                let (mut socket, _) = listener.accept().await?;
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(socket.read_u8().await?);
                }
                let mut body = [0; 8];
                socket.read_exact(&mut body).await?;
                assert_eq!(&body, b"SELECT 1");
                socket.write_all(response.as_bytes()).await?;
                if stall {
                    std::future::pending::<()>().await;
                }
            }
            Ok(())
        });
        Ok((url, task))
    }

    #[tokio::test]
    async fn http_routes_round_robin_independent_of_pool_size()
    -> Result<(), Box<dyn std::error::Error>> {
        for connections in [1, 3] {
            let (one, first) = http_server(
                "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 3\r\nConnection: close\r\n\r\none",
                3,
                false,
            ).await?;
            let (two, second) = http_server(
                "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 3\r\nConnection: close\r\n\r\ntwo",
                3,
                false,
            ).await?;
            let engine = Engine::clickhouse_http(
                &format!(" {one}, {two} "),
                connections,
                false,
                Duration::from_secs(1),
            )?;
            if let EngineKind::ClickhouseHttp { clients, .. } = &engine.kind {
                assert_eq!(clients.len(), connections.max(2));
            }
            for index in 0..6 {
                let expected = if index % 2 == 0 { "one" } else { "two" };
                assert_eq!(
                    engine.execute(index, "SELECT 1").await,
                    Err(format!("500 Internal Server Error: {expected}"))
                );
            }
            first.await??;
            second.await??;
        }
        Ok(())
    }

    #[tokio::test]
    async fn spark_execute_times_out() -> Result<(), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let channel =
            Endpoint::from_shared(format!("http://{}", listener.local_addr()?))?.connect_lazy();
        let engine = Engine {
            kind: EngineKind::SparkConnect(vec![SparkConnection {
                client: SparkConnectServiceClient::new(channel),
                session_id: uuid::Uuid::new_v4().to_string(),
            }]),
            request_timeout: Duration::from_millis(50),
        };
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), engine.execute(0, "SELECT 1")).await?,
            Err("request timed out after 0.050 seconds".to_string())
        );
        Ok(())
    }

    #[tokio::test]
    async fn http_timeout_bounds_headers_and_body() -> Result<(), Box<dyn std::error::Error>> {
        for response in ["", "HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n"] {
            let (url, server) = http_server(response, 1, true).await?;
            let engine = Engine::clickhouse_http(&url, 1, false, Duration::from_millis(50))?;
            let outcome =
                tokio::time::timeout(Duration::from_secs(2), engine.execute(0, "SELECT 1")).await;
            server.abort();
            assert_eq!(
                outcome?,
                Err("request timed out after 0.050 seconds".to_string())
            );
        }
        Ok(())
    }
}
