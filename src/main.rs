use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use axum::{
    http::StatusCode,
    extract::State,
    routing::post,
    Json, Router
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;

#[derive(Deserialize)]
struct CreateUserRequest {
    user_name: String
}

#[derive(Deserialize)]
struct CreateRoomRequest {
    user_name: String,
    room_name: String,
}

#[derive(Deserialize)]
struct CreateMessageRequest {
    user_name: String,
    room_name: String,
    message_content: String,
}

#[derive(Deserialize)]
struct JoinRoomRequest {
    user_name: String,
    room_name: String,
}

#[derive(Deserialize)]
struct GetUserRoomsRequest {
    user_name: String,
}

#[derive(Deserialize)]
struct GetRoomMessagesRequest {
    user_name: String,
    room_name: String,
}

#[derive(Serialize, Clone)]
struct Message {
    author: String,
    content: String,
}

#[derive(Clone)]
struct AppState {
    users:  Arc<Mutex<HashMap<String, HashSet<String>>>>,
    rooms:  Arc<Mutex<HashMap<String, Vec<Message>>>>
}

#[tokio::main]
async fn main() {
    let state = AppState {
        users: Arc::new(Mutex::new(HashMap::new())),
        rooms: Arc::new(Mutex::new(HashMap::new()))
    };

    let app = Router::new()
    .route("/user/create", post(create_user))
    .route("/room/create", post(create_room))
    .route("/message/create", post(create_message))
    .route("/room/join", post(join_room))
    .route("/user/get_rooms", post(get_user_rooms))
    .route("/room/get_messages", post(get_room_messages))
    .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:3000")
        .await
        .expect("failed to bind port");

    println!("Server running on http://localhost:3000");

    axum::serve(listener, app)
        .await
        .unwrap();
}

async fn create_user(
    State(state): State<AppState>,
    Json(payload): Json<CreateUserRequest>,
) -> Result<Json<String>, (StatusCode, String)> {
    let mut users = state.users.lock();

    if users.contains_key(&payload.user_name) {
        return Err((StatusCode::FORBIDDEN, format!("user_name {} already taken", payload.user_name)));
    }

    users.insert(payload.user_name.clone(), HashSet::new());

    return Ok(Json(format!("user {} created", payload.user_name)));
}

async fn create_room(
    State(state): State<AppState>,
    Json(payload): Json<CreateRoomRequest>,
) -> Result<Json<String>, (StatusCode, String)> {
    let mut users = state.users.lock();
    let mut rooms = state.rooms.lock();

    if !users.contains_key(&payload.user_name) {
        return Err((StatusCode::NOT_FOUND, format!("user {} not found", payload.user_name)));
    }

    if rooms.contains_key(&payload.room_name) {
        return Err((StatusCode::FORBIDDEN, format!("room_name {} already taken", payload.room_name)));
    }

    rooms.insert(payload.room_name.clone(), vec![]);

    if let Some(user) = users.get_mut(&payload.user_name) {
        user.insert(payload.room_name.clone());
    }

    return Ok(Json(format!("{} created room {}", payload.user_name, payload.room_name)));
}

async fn create_message(
    State(state): State<AppState>,
    Json(payload): Json<CreateMessageRequest>,
) -> Result<Json<String>, (StatusCode, String)> {
    let users = state.users.lock();
    let mut rooms = state.rooms.lock();

    if !users.contains_key(&payload.user_name) {
        return Err((StatusCode::NOT_FOUND, format!("user {} not found", payload.user_name)));
    }

    if !rooms.contains_key(&payload.room_name) {
        return Err((StatusCode::NOT_FOUND, format!("room {} not found", payload.room_name)));
    }

    if let Some(user) = users.get(&payload.user_name) {
        if !user.contains(&payload.room_name) {
            return Err((StatusCode::FORBIDDEN, format!("user {} is not a member of room {}", payload.user_name, payload.room_name)));
        }
    }

    let msg = Message {
        author: payload.user_name,
        content: payload.message_content,
    };

    if let Some(room) = rooms.get_mut(&payload.room_name) {
        room.push(msg);
    }

    return Ok(Json("message sent".to_string()));
}

async fn join_room(
    State(state): State<AppState>,
    Json(payload): Json<JoinRoomRequest>,
) -> Result<Json<String>, (StatusCode, String)> {
    let mut users = state.users.lock();
    let rooms = state.rooms.lock();

    if !users.contains_key(&payload.user_name) {
        return Err((StatusCode::NOT_FOUND, format!("user {} not found", payload.user_name)));
    }

    if !rooms.contains_key(&payload.room_name) {
        return Err((StatusCode::NOT_FOUND, format!("room {} not found", payload.room_name)));
    }

    if let Some(user) = users.get(&payload.user_name) {
        if user.contains(&payload.room_name) {
            return Err((StatusCode::FORBIDDEN, format!("user {} is already a member of room {}", payload.user_name, payload.room_name)));
        }
    }

    if let Some(user) = users.get_mut(&payload.user_name) {
        user.insert(payload.room_name.clone());
    }

    return Ok(Json(format!("{} joined room {}", payload.user_name, payload.room_name)));
}

async fn get_user_rooms(
    State(state): State<AppState>,
    Json(payload): Json<GetUserRoomsRequest>,
) -> Result<Json<HashSet<String>>, (StatusCode, String)> {
    let users = state.users.lock();

    if !users.contains_key(&payload.user_name) {
        return Err((StatusCode::NOT_FOUND, format!("user {} not found", payload.user_name)));
    }

    return Ok(Json(users.get(&payload.user_name).cloned().unwrap()));
}

async fn get_room_messages(
    State(state): State<AppState>,
    Json(payload): Json<GetRoomMessagesRequest>,
) -> Result<Json<Vec<Message>>, (StatusCode, String)> {
    let users = state.users.lock();
    let rooms = state.rooms.lock();

    if !users.contains_key(&payload.user_name) {
        return Err((StatusCode::NOT_FOUND, format!("user {} not found", payload.user_name)));
    }

    if !rooms.contains_key(&payload.room_name) {
        return Err((StatusCode::NOT_FOUND, format!("room {} not found", payload.room_name)));
    }

    if let Some(user) = users.get(&payload.user_name) {
        if !user.contains(&payload.room_name) {
            return Err((StatusCode::FORBIDDEN, format!("user {} is not a member of room {}", payload.user_name, payload.room_name)));
        }
    }

    return Ok(Json(rooms.get(&payload.room_name).cloned().unwrap()));
}