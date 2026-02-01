mod handlers;
mod models;

use std::collections::HashMap;
use std::collections::HashSet;
use std::convert::Infallible;
use std::sync::Arc;

use crate::handlers::*;
use crate::models::*;
use axum::{
    Json, Router,
    extract::{Query, State},
    http::StatusCode,
    response::{
        Sse,
        sse::{Event, KeepAlive},
    },
    routing::{get, post},
};
use dotenv::dotenv;
use futures_util::Stream;
use parking_lot::Mutex;
use serde::Serialize;
use sqlx::{FromRow, PgPool};
use std::env;
use tokio::net::TcpListener;
use tokio::sync::broadcast;

const BROADCAST_CHANNEL_CAPACITY: usize = 100;

#[derive(Serialize, Clone, FromRow)]
struct Message {
    author: String,
    content: String,
}

#[derive(Clone)]
struct AppState {
    db: PgPool,
    room_channels: Arc<Mutex<HashMap<String, broadcast::Sender<Message>>>>,
}

#[tokio::main]
async fn main() {
    dotenv().ok();

    let database_url = env::var("DATABASE_URL").unwrap();

    let db = sqlx::postgres::PgPool::connect(&database_url)
        .await
        .expect("db connection error");

    sqlx::migrate!("./migrations")
        .run(&db)
        .await
        .expect("migrate failure");

    let state = AppState {
        db,
        room_channels: Arc::new(Mutex::new(HashMap::new())),
    };

    let app = Router::new()
        .route("/user/create", post(create_user))
        .route("/room/create", post(create_room))
        .route("/message/create", post(create_message))
        .route("/room/join", post(join_room))
        .route("/user/get_rooms", post(get_user_rooms))
        .route("/room/get_messages", post(get_room_messages))
        .route("/room/subscribe", get(subscribe_room))
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:3000")
        .await
        .expect("failed to bind port");

    println!("Server running on http://localhost:3000");

    axum::serve(listener, app).await.unwrap();
}

async fn create_user(
    State(state): State<AppState>,
    Json(payload): Json<CreateUserRequest>,
) -> Result<Json<String>, (StatusCode, String)> {
    sqlx::query("INSERT INTO users (username) VALUES ($1)")
        .bind(&payload.user_name)
        .execute(&state.db)
        .await
        .map_err(|e| match e.as_database_error() {
            Some(db_err) if db_err.is_unique_violation() => {
                (StatusCode::CONFLICT, "username taken".into())
            }
            _ => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        })?;

    Ok(Json(format!("user {} created", payload.user_name)))
}

async fn create_room(
    State(state): State<AppState>,
    Json(payload): Json<CreateRoomRequest>,
) -> Result<Json<String>, (StatusCode, String)> {
    let user = get_user_by_username(&state.db, &payload.user_name).await?;

    let room =
        sqlx::query_as::<_, RoomRecord>("INSERT INTO rooms (name) VALUES ($1) RETURNING id, name")
            .bind(&payload.room_name)
            .fetch_one(&state.db)
            .await
            .map_err(|e| match e.as_database_error() {
                Some(db_err) if db_err.is_unique_violation() => {
                    (StatusCode::CONFLICT, "room name taken".into())
                }
                _ => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
            })?;

    sqlx::query("INSERT INTO user_rooms (user_id, room_id) VALUES ($1, $2)")
        .bind(user.id)
        .bind(room.id)
        .execute(&state.db)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let (tx, _rx) = broadcast::channel(BROADCAST_CHANNEL_CAPACITY);

    let mut room_channels = state.room_channels.lock();
    room_channels.insert(room.name.clone(), tx);
    drop(room_channels);

    Ok(Json(format!(
        "{} created room {}",
        user.username, room.name
    )))
}

async fn create_message(
    State(state): State<AppState>,
    Json(payload): Json<CreateMessageRequest>,
) -> Result<Json<String>, (StatusCode, String)> {
    let user = get_user_by_username(&state.db, &payload.user_name).await?;

    let room = get_room_by_name(&state.db, &payload.room_name).await?;

    let is_member = check_room_membership(&state.db, user.id, room.id).await?;

    if !is_member {
        return Err((
            StatusCode::FORBIDDEN,
            format!(
                "user {} is not a member of room {}",
                user.username, room.name
            ),
        ));
    }

    sqlx::query("INSERT INTO messages (author_id, room_id, content) VALUES ($1, $2, $3)")
        .bind(user.id)
        .bind(room.id)
        .bind(&payload.message_content)
        .execute(&state.db)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let msg = Message {
        author: user.username,
        content: payload.message_content,
    };

    let room_channels = state.room_channels.lock();
    if let Some(room_channel) = room_channels.get(&room.name) {
        let _ = room_channel.send(msg.clone());
    }
    drop(room_channels);

    Ok(Json("message sent".to_string()))
}

async fn join_room(
    State(state): State<AppState>,
    Json(payload): Json<JoinRoomRequest>,
) -> Result<Json<String>, (StatusCode, String)> {
    let user = get_user_by_username(&state.db, &payload.user_name).await?;

    let room = get_room_by_name(&state.db, &payload.room_name).await?;

    sqlx::query("INSERT INTO user_rooms (user_id, room_id) VALUES ($1, $2)")
        .bind(user.id)
        .bind(room.id)
        .execute(&state.db)
        .await
        .map_err(|e| match e.as_database_error() {
            Some(db_err) if db_err.is_unique_violation() => (
                StatusCode::CONFLICT,
                format!(
                    "user {} is already a member of room {}",
                    user.username, room.name
                ),
            ),
            _ => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        })?;

    Ok(Json(format!("{} joined room {}", user.username, room.name)))
}

async fn get_user_rooms(
    State(state): State<AppState>,
    Json(payload): Json<GetUserRoomsRequest>,
) -> Result<Json<HashSet<String>>, (StatusCode, String)> {
    let user = get_user_by_username(&state.db, &payload.user_name).await?;

    let rooms = sqlx::query_as::<_, (String,)>(
        "SELECT r.name 
         FROM rooms r
         JOIN user_rooms ur ON r.id = ur.room_id
         WHERE ur.user_id = $1",
    )
    .bind(user.id)
    .fetch_all(&state.db)
    .await
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    // convert to HashSet
    let room_names: HashSet<String> = rooms.into_iter().map(|(name,)| name).collect();

    Ok(Json(room_names))
}

async fn get_room_messages(
    State(state): State<AppState>,
    Json(payload): Json<GetRoomMessagesRequest>,
) -> Result<Json<Vec<Message>>, (StatusCode, String)> {
    let user = get_user_by_username(&state.db, &payload.user_name).await?;

    let room = get_room_by_name(&state.db, &payload.room_name).await?;

    let is_member = check_room_membership(&state.db, user.id, room.id).await?;

    if !is_member {
        return Err((
            StatusCode::FORBIDDEN,
            format!(
                "user {} is not a member of room {}",
                user.username, room.name
            ),
        ));
    }

    let messages = sqlx::query_as::<_, Message>(
        "SELECT u.username as author, m.content 
     FROM messages m
     JOIN users u ON m.author_id = u.id
     WHERE m.room_id = $1 
     ORDER BY m.created_at ASC",
    )
    .bind(room.id)
    .fetch_all(&state.db)
    .await
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    Ok(Json(messages))
}

async fn subscribe_room(
    State(state): State<AppState>,
    Query(payload): Query<SubscribeRoomRequest>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, (StatusCode, String)> {
    let user = get_user_by_username(&state.db, &payload.user_name).await?;

    let room = get_room_by_name(&state.db, &payload.room_name).await?;

    let is_member = check_room_membership(&state.db, user.id, room.id).await?;

    if !is_member {
        return Err((
            StatusCode::FORBIDDEN,
            format!(
                "user {} is not a member of room {}",
                user.username, room.name
            ),
        ));
    }

    let mut room_channels = state.room_channels.lock();
    let room_channel = room_channels.entry(room.name.clone()).or_insert_with(|| {
        let (tx, _rx) = broadcast::channel(BROADCAST_CHANNEL_CAPACITY);
        tx
    });
    let mut rx = room_channel.subscribe();
    drop(room_channels);

    let stream = async_stream::stream! {
        loop {
         match rx.recv().await {
                Ok(msg) => {
                    yield Ok(Event::default().json_data(msg).unwrap());
                }
                Err(_) => break,
            }
        }
    };

    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}
