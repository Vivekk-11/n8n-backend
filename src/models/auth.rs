use serde::{Serialize, Deserialize};
use validator::Validate;

#[derive(Serialize, Deserialize)]
pub struct Claims {
    pub sub: String,
    pub iat: i64,
    pub exp: i64,
}

#[derive(Debug, Deserialize, Validate)]
pub struct SigninRequest {
    #[validate(email(message = "Invalid Email"))]
    pub email: String,

    #[validate(length(min = 8, max = 16, message = "Invalid Password"))]
    pub password: String,
}
