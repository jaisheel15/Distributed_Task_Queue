use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub struct Task {
    pub id: String,
    pub payload: String,
    pub max_retries: u32,
    pub retries: u32,
    pub queue: String,
}
