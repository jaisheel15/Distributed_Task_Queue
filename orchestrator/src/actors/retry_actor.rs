use actix::prelude::*;
use redis::AsyncCommands;
use deadpool_redis::Pool;

use super::queue_actor::{QueueActor, MoveFromRetry};

pub struct RetryActor {
	pub redis_pool: Pool,
	pub queue_actor: Addr<QueueActor>,
}

impl RetryActor {
	pub fn new(redis_pool: Pool, queue_actor: Addr<QueueActor>) -> Self {
		Self {
			redis_pool,
			queue_actor,
		}
	}
}

/// Message to add a task to the retry ZSET with a scheduled retry time
#[derive(Message)]
#[rtype(result = "Result<(), anyhow::Error>")]
pub struct AddRetryTask {
	pub queue: String,
	pub task_json: String,
	pub next_ts: i64, // unix timestamp in milliseconds
}

/// Message to process ready retry tasks and move them back to the main queue
#[derive(Message)]
#[rtype(result = "Result<usize, anyhow::Error>")]
pub struct ProcessRetryQueue {
	pub queue: String,
}

impl Actor for RetryActor {
	type Context = Context<Self>;
}

impl Handler<AddRetryTask> for RetryActor {
	type Result = ResponseFuture<Result<(), anyhow::Error>>;

	fn handle(&mut self, msg: AddRetryTask, _ctx: &mut Self::Context) -> Self::Result {
		let pool = self.redis_pool.clone();
		Box::pin(async move {
			let mut conn = pool.get().await?;

			// ZADD retry:{queue} next_ts task_json
			conn.zadd(
				format!("retry:{}", msg.queue),
				msg.task_json,
				msg.next_ts
			)
			.await
			.map(|_: i64| ())
			.map_err(|e| anyhow::anyhow!(e))
		})
	}
}

impl Handler<ProcessRetryQueue> for RetryActor {
	type Result = ResponseFuture<Result<usize, anyhow::Error>>;

	fn handle(&mut self, msg: ProcessRetryQueue, _ctx: &mut Self::Context) -> Self::Result {
		let pool = self.redis_pool.clone();
		let queue_actor = self.queue_actor.clone();
		let queue = msg.queue.clone();

		Box::pin(async move {
			let mut conn = pool.get().await?;
			let now_ms = chrono::Utc::now().timestamp_millis();
			let retry_key = format!("retry:{}", queue);

			let mut processed_count = 0;

			// Process up to 50 ready tasks
			loop {
				// ZRANGEBYSCORE retry:{queue} -inf now LIMIT 0 1
				let ready_tasks: Vec<String> = conn.zrangebyscore_limit(
					&retry_key,
					"-inf",
					now_ms,
					0,
					1
				)
				.await
				.map_err(|e| anyhow::anyhow!(e))?;

				if ready_tasks.is_empty() {
					break;
				}

				// Only process up to 50 tasks per call
				if processed_count >= 50 {
					break;
				}

				let task_json = &ready_tasks[0];

				// Remove from retry ZSET
				let removed: i64 = conn.zrem(&retry_key, task_json)
					.await
					.map_err(|e| anyhow::anyhow!(e))?;

				if removed > 0 {
					// Send task back to QueueActor
					queue_actor
						.send(MoveFromRetry {
							queue: queue.clone(),
							task_json: task_json.clone(),
						})
						.await??;

					processed_count += 1;
				}
			}

			Ok(processed_count)
		})
	}
}
