use super::{ApiError, ControlState};
use crate::store::{StateStore, UiEventPage};
use axum::{
    Router,
    extract::{Query, State},
    http::{HeaderMap, header},
    response::{
        IntoResponse,
        sse::{Event, KeepAlive, Sse},
    },
    routing::get,
};
use futures_util::stream;
use serde::Deserialize;
use std::{convert::Infallible, sync::Arc, time::Duration};
use tokio::sync::broadcast;

pub(super) fn routes() -> Router<Arc<ControlState>> {
    Router::new().route("/v1/events/stream", get(handle_stream))
}

#[derive(Deserialize)]
struct StreamQuery {
    after_seq: Option<u64>,
}

async fn handle_stream(
    State(state): State<Arc<ControlState>>,
    Query(query): Query<StreamQuery>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let after = headers
        .get("last-event-id")
        .filter(|value| !value.is_empty())
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|text| text.parse::<u64>().ok())
                .ok_or_else(|| ApiError::BadRequest("invalid Last-Event-ID".into()))
        })
        .transpose()?
        .or(query.after_seq);
    open_stream(state.store.clone(), after).await
}

async fn open_stream(store: StateStore, after: Option<u64>) -> Result<impl IntoResponse, ApiError> {
    // Subscribe before taking the SQLite snapshot. Broadcasts are wakeups; SQLite
    // remains the source of truth, including when a receiver falls behind.
    let receiver = store.subscribe_ui_events();
    let first_page = store.ui_events_page(after).await?;
    let mut cursor = after.unwrap_or(first_page.high_water as u64);
    let events = frames(first_page, &mut cursor);
    let backend = (store, receiver, cursor, events);
    let stream = stream::unfold(
        backend,
        |(store, mut receiver, mut cursor, mut events)| async move {
            loop {
                if let Some(event) = events.next() {
                    return Some((
                        Ok::<_, Infallible>(event),
                        (store, receiver, cursor, events),
                    ));
                }
                let page = match store.ui_events_page(Some(cursor)).await {
                    Ok(page) => page,
                    Err(error) => {
                        tracing::warn!(%error, "UI event stream read failed");
                        return None;
                    }
                };
                events = frames(page, &mut cursor);
                if events.len() == 0
                    && matches!(
                        receiver.recv().await,
                        Err(broadcast::error::RecvError::Closed)
                    )
                {
                    return None;
                }
            }
        },
    );
    let mut response = Sse::new(stream)
        .keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("keepalive"),
        )
        .into_response();
    response.headers_mut().insert(
        header::HeaderName::from_static("x-accel-buffering"),
        header::HeaderValue::from_static("no"),
    );
    Ok(response)
}

fn frames(page: UiEventPage, cursor: &mut u64) -> std::vec::IntoIter<Event> {
    if page.needs_resync {
        *cursor = page.high_water as u64;
        return vec![
            Event::default()
                .id(page.high_water.to_string())
                .event("resync_required")
                .data("{}"),
        ]
        .into_iter();
    }
    let mut events = Vec::with_capacity(page.events.len());
    for row in page.events {
        *cursor = row.seq as u64;
        events.push(
            Event::default()
                .id(row.seq.to_string())
                .event(row.event_type)
                .data(row.payload_json),
        );
    }
    events.into_iter()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use feno_protocol::{ApprovalDecisionValue, CroftKind, RunMode, ui_api::UiSseEvent};
    use http_body_util::BodyExt;
    use serde_json::json;

    async fn read_event(body: &mut Body, id: i64, event_type: &str) -> UiSseEvent {
        let frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
            .await
            .expect("event timed out")
            .unwrap()
            .unwrap();
        let data = frame.into_data().unwrap();
        let text = std::str::from_utf8(&data).unwrap();
        assert!(
            text.lines().any(|line| line == format!("id: {id}")),
            "{text}"
        );
        assert!(
            text.lines()
                .any(|line| line == format!("event: {event_type}")),
            "{text}"
        );
        let payload: serde_json::Value = serde_json::from_str(
            text.lines()
                .find_map(|line| line.strip_prefix("data: "))
                .unwrap(),
        )
        .unwrap();
        serde_json::from_value(json!({ "type": event_type, "data": payload })).unwrap()
    }

    #[tokio::test]
    async fn sse_replay_ring_buffer_test() {
        let store = StateStore::open_in_memory_or_temp().await.unwrap();
        store
            .upsert_agent("a", "a", CroftKind::Native, None, None)
            .await
            .unwrap();
        let mut live = open_stream(store.clone(), None)
            .await
            .unwrap()
            .into_response()
            .into_body();
        let mut wake = store.subscribe_ui_events();
        let run = store
            .create_run_with_initial_turn("a", None, RunMode::Readonly, "goal", None, "goal")
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), wake.recv())
            .await
            .unwrap()
            .unwrap();
        read_event(&mut live, 1, "run.created").await;
        read_event(&mut live, 2, "run.step_completed").await;
        store
            .claim_next_run_for_agent("a", 1, 60_000)
            .await
            .unwrap();
        read_event(&mut live, 3, "run.updated").await;
        store.transition_run_state(&run, "SLEEPING").await.unwrap();
        read_event(&mut live, 4, "run.updated").await;
        store.wake_sleeping_runs("a").await.unwrap();
        read_event(&mut live, 5, "run.updated").await;
        drop(live);

        store
            .claim_next_run_for_agent("a", 1, 60_000)
            .await
            .unwrap();
        let approval = store
            .park_for_approval(
                &run,
                1,
                "call",
                "tool",
                &json!({"arg": "value"}),
                "review",
                60_000,
                None,
            )
            .await
            .unwrap();
        let mut replay = open_stream(store.clone(), Some(5))
            .await
            .unwrap()
            .into_response()
            .into_body();
        store
            .record_approval_decision(
                &approval.id,
                ApprovalDecisionValue::Approved,
                "operator",
                None,
            )
            .await
            .unwrap();
        read_event(&mut replay, 6, "run.updated").await;
        assert_eq!(
            read_event(&mut replay, 7, "approval.created").await,
            UiSseEvent::ApprovalCreated(feno_protocol::ui_api::ApprovalChange {
                run_id: run.clone(),
                agent_id: "a".into(),
                approval: approval.clone(),
            }),
        );
        read_event(&mut replay, 8, "run.updated").await;
        read_event(&mut replay, 9, "approval.decided").await;
        read_event(&mut replay, 10, "run.updated").await;
        drop(replay);

        sqlx::query(
            "WITH RECURSIVE n(i) AS (
            VALUES (1) UNION ALL SELECT i+1 FROM n WHERE i < 10000
        ) INSERT INTO ui_events(event_type, payload_json, created_at)
          SELECT 'routine.updated', '{\"routine_id\":\"r\",\"agent_id\":\"a\"}', ?1 FROM n",
        )
        .bind(StateStore::now_ms())
        .execute(&store.writer)
        .await
        .unwrap();
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ui_events")
            .fetch_one(&store.reader)
            .await
            .unwrap();
        assert_eq!(count, 10_000);
        let mut boundary = open_stream(store.clone(), Some(10))
            .await
            .unwrap()
            .into_response()
            .into_body();
        read_event(&mut boundary, 11, "routine.updated").await;
        drop(boundary);
        let mut resync = open_stream(store.clone(), Some(5))
            .await
            .unwrap()
            .into_response()
            .into_body();
        read_event(&mut resync, 10010, "resync_required").await;
        store.transition_run_state(&run, "CANCELLED").await.unwrap();
        read_event(&mut resync, 10011, "run.finished").await;
    }

    #[tokio::test]
    async fn expired_events_require_resync_even_before_physical_pruning() {
        let store = StateStore::open_in_memory_or_temp().await.unwrap();
        store
            .upsert_agent("a", "a", CroftKind::Native, None, None)
            .await
            .unwrap();
        store
            .create_run_with_initial_turn("a", None, RunMode::Readonly, "goal", None, "goal")
            .await
            .unwrap();
        sqlx::query("UPDATE ui_events SET created_at = 0")
            .execute(&store.writer)
            .await
            .unwrap();
        let mut replay = open_stream(store.clone(), Some(1))
            .await
            .unwrap()
            .into_response()
            .into_body();
        read_event(&mut replay, 2, "resync_required").await;
        store.prune_ui_events().await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ui_events")
            .fetch_one(&store.reader)
            .await
            .unwrap();
        assert_eq!(count, 0);
    }
}
