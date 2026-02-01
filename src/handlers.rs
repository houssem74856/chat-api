use axum::http::StatusCode;
use sqlx::PgPool;

#[derive(sqlx::FromRow)]
pub struct UserRecord {
    pub id: i32,
    pub username: String,
}

#[derive(sqlx::FromRow)]
pub struct RoomRecord {
    pub id: i32,
    pub name: String,
}

pub async fn get_user_by_username(
    db: &PgPool,
    username: &str,
) -> Result<UserRecord, (StatusCode, String)> {
    let user =
        sqlx::query_as::<_, UserRecord>("SELECT id, username FROM users WHERE username = $1")
            .bind(username)
            .fetch_optional(db)
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    match user {
        Some(u) => Ok(u),
        None => Err((
            StatusCode::NOT_FOUND,
            format!("user {} not found", username),
        )),
    }
}

pub async fn get_room_by_name(
    db: &PgPool,
    room_name: &str,
) -> Result<RoomRecord, (StatusCode, String)> {
    let room = sqlx::query_as::<_, RoomRecord>("SELECT id, name FROM rooms WHERE name = $1")
        .bind(room_name)
        .fetch_optional(db)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    match room {
        Some(r) => Ok(r),
        None => Err((
            StatusCode::NOT_FOUND,
            format!("room {} not found", room_name),
        )),
    }
}

pub async fn check_room_membership(
    db: &PgPool,
    user_id: i32,
    room_id: i32,
) -> Result<bool, (StatusCode, String)> {
    let count = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM user_rooms WHERE user_id = $1 AND room_id = $2",
    )
    .bind(user_id)
    .bind(room_id)
    .fetch_one(db)
    .await
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    Ok(count == 1)
}
