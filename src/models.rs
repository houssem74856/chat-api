use serde::Deserialize;

#[derive(Deserialize)]
pub struct User {
    pub user_name: String,
}

pub type CreateUserRequest = User;
pub type GetUserRoomsRequest = User;

#[derive(Deserialize)]
pub struct UserRoom {
    pub user_name: String,
    pub room_name: String,
}

pub type CreateRoomRequest = UserRoom;
pub type JoinRoomRequest = UserRoom;
pub type GetRoomMessagesRequest = UserRoom;
pub type SubscribeRoomRequest = UserRoom;

#[derive(Deserialize)]
pub struct CreateMessageRequest {
    pub user_name: String,
    pub room_name: String,
    pub message_content: String,
}
