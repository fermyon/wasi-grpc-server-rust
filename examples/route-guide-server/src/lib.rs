pub mod route_guide {
    tonic::include_proto!("routeguide");
}

use route_guide::route_guide_server::RouteGuide;
use route_guide::route_guide_server::RouteGuideServer;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures::{SinkExt, Stream};
use spin_sdk::{http, time, wasip3};
use tonic::{Request, Response, Status, Streaming};

#[spin_sdk::http_service]
async fn handle(req: spin_sdk::http::Request) -> impl spin_sdk::http::IntoResponse {
    spin_sdk::http::grpc::serve(RouteGuideServer::new(Svc), req).await
}

struct Svc;

#[tonic::async_trait]
impl RouteGuide for Svc {
    async fn get_feature(&self, request: Request<route_guide::Point>) -> Result<Response<route_guide::Feature>, Status> {
        let lat = request.get_ref().latitude;

        let name = if lat < 0 {
            "west"
        } else if lat > 0 {
            "east"
        } else {
            "on the meridian"
        };

        let feat = route_guide::Feature { name: name.into(), ..Default::default() };

        Ok(Response::new(feat))
    }

    type ListFeaturesStream = std::pin::Pin<Box<dyn Stream<Item=Result<route_guide::Feature, Status>> + Send + 'static>>;

    async fn list_features(&self, _request: Request<route_guide::Rectangle>) -> Result<Response<Self::ListFeaturesStream>, Status> {
        let (mut tx, rx) = futures::channel::mpsc::channel(1024);

        wasip3::spawn(async move {
            let pages = [
                "https://www.fermyon.com/blog/sqlite-is-edge-scale",
                "https://www.fermyon.com/blog/openapi-docs-for-spin-with-rust",
                "https://www.fermyon.com/blog/building-a-graphql-api-with-fwf"
            ];

            for page in pages {
                let req = http::Request::get(page).body(http::EmptyBody::new()).unwrap();
                let resp = http::send(req).await;

                let res = match resp {
                    Ok(r) => Ok(route_guide::Feature { name: format!("{page} has content-len {:?}", r.headers().get("content-length").and_then(|hv| hv.to_str().ok())), location: None }),
                    Err(e) => Err(Status::from_error(Box::new(e)))
                };

                if tx.send(res).await.is_err() {
                    break;
                }
            }
        });

        Ok(Response::new(Box::pin(rx)))
    }

    async fn record_route(&self, request: Request<Streaming<route_guide::Point>>) -> Result<Response<route_guide::RouteSummary>, Status> {
        let mut req = request;
        let r = req.get_mut();

        let mut distance = 0;
        let mut count = 0;
        let mut last_pt = None;

        loop {
            let Some(pt) = r.message().await? else {
                break;
            };

            count = count + 1;

            if let Some(last) = last_pt {
                distance = distance + dist(last, pt);
            }

            last_pt = Some(pt);
        }

        Ok(Response::new(route_guide::RouteSummary { point_count: count, feature_count: 0, distance, elapsed_time: 0 }))
    }

    type RouteChatStream = std::pin::Pin<Box<dyn Stream<Item = Result<route_guide::RouteNote, Status> > + Send + 'static>>;

    async fn route_chat(&self, request: Request<Streaming<route_guide::RouteNote>>) -> Result<Response<Self::RouteChatStream>, Status> {
        let mut req_stm = request.into_inner();
        let client_gone = Arc::new(AtomicBool::new(false));
        let client_gone_awr = client_gone.clone();

        let (mut tx, rx) = futures::channel::mpsc::channel(1024);

        wasip3::spawn(async move {
            loop {
                match req_stm.message().await {
                    Err(_st) => {
                        client_gone_awr.store(true, Ordering::Relaxed);
                        break;  // should look at the status code
                    }
                    Ok(None) => {
                        client_gone_awr.store(true, Ordering::Relaxed);
                        break
                    }
                    Ok(Some(msg)) => push_chat_msg(msg).await.unwrap(),
                }
            }
        });

        wasip3::spawn(async move {
            let mut last_seen = None;

            loop {
                let Some((chat_msg, seq_no)) = next_chat_msg(&last_seen).await.unwrap() else {
                    time::sleep(Duration::from_millis(100)).await;
                    continue;
                };

                last_seen = Some(seq_no);

                if let Err(e) = tx.send(Ok(chat_msg)).await {
                    if e.is_disconnected() {
                        break;
                    }
                    if e.is_full() {
                        time::sleep(Duration::from_millis(250)).await;
                    }
                }

                if client_gone.load(Ordering::Relaxed) {
                    break;
                }
            }
        });

        Ok(tonic::Response::new(Box::pin(rx)))
    }
}

use spin_sdk::sqlite::{Connection, Value};

async fn push_chat_msg(msg: route_guide::RouteNote) -> anyhow::Result<()> {
    let conn = Connection::open_default().await?;

    let lat = msg.location.map(|loc| Value::Integer(loc.latitude.into())).unwrap_or(Value::Null);
    let long = msg.location.map(|loc| Value::Integer(loc.longitude.into())).unwrap_or(Value::Null);
    let msg_text = Value::Text(msg.message);

    let res = conn.execute("INSERT INTO route_notes(lat, long, msg_text) VALUES (?, ?, ?)", [lat, long, msg_text]).await?;
    res.collect().await?;

    Ok(())
}

async fn next_chat_msg(last_seen: &Option<i64>) -> anyhow::Result<Option<(route_guide::RouteNote, i64)>> {
    let conn = Connection::open_default().await?;

    let res = match last_seen {
        Some(last_seen) => conn.execute("SELECT seq_no, lat, long, msg_text FROM route_notes WHERE seq_no > ? ORDER BY seq_no LIMIT 1", [Value::Integer(*last_seen)]).await?,
        None => conn.execute("SELECT seq_no, lat, long, msg_text FROM route_notes ORDER BY seq_no DESC LIMIT 1", []).await?,
    };

    let res = res.collect().await?;

    match res.len() {
        0 => Ok(None),
        1 => {
            let row = &res[0];
            let seq_no = row.get::<i64>(0).unwrap();
            let location = match (row.get::<i32>(1), row.get::<i32>(2)) {
                (Some(latitude), Some(longitude)) => Some(route_guide::Point { latitude, longitude }),
                (None, None) => None,
                _ => anyhow::bail!("only one location coord"),
            };
            let message = row.get::<&str>(3).unwrap().to_owned();
            Ok(Some((route_guide::RouteNote { location, message }, seq_no)))
        }
        _ => anyhow::bail!("that's not how LIMIT 1 works"),
    }
}

fn dist(pt1: route_guide::Point, pt2: route_guide::Point) -> i32 {
    let latd = pt1.latitude - pt2.latitude;
    let longd = pt1.longitude - pt2.longitude;
    let d = f64::sqrt((latd * latd + longd * longd) as f64);
    d as i32
}
