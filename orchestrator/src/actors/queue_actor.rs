use actix::prelude::*;
use redis::AsyncCommands;
use deadpool_redis::Pool;

use crate::models::task::Task;

#[derive(Clone)]
pub struct QueueActor {
	pub redis_pool: Pool,
}

impl QueueActor {
	pub fn new(redis_pool: Pool) -> Self {
		Self { redis_pool }
	}
}

/// Message to enqueue a task onto a named queue
#[derive(Message)]
#[rtype(result = "Result<(), anyhow::Error>")]
pub struct EnqueueTask {
	pub queue: String,
	pub task_json: String,
}

/// Message to get the length of a queue
#[derive(Message)]
#[rtype(result = "Result<usize, anyhow::Error>")]
pub struct GetQueueLength {
	pub queue: String,
}

/// Message to move a task from retry queue back to main queue
#[derive(Message)]
#[rtype(result = "Result<(), anyhow::Error>")]
pub struct MoveFromRetry {
	pub queue: String,
	pub task_json: String,
}

/// Message to pop a task from a named queue
#[derive(Message)]
#[rtype(result = "Result<Option<Task>, anyhow::Error>")]
pub struct Pop {
	pub queue: String,
}


impl Actor for QueueActor {
	type Context = Context<Self>;
}

impl Handler<EnqueueTask> for QueueActor {
	type Result = ResponseFuture<Result<(), anyhow::Error>>;

	fn handle(&mut self, msg: EnqueueTask, _ctx: &mut Self::Context) -> Self::Result {
		let pool = self.redis_pool.clone();
		Box::pin(async move {
			let mut conn = pool.get().await?;
			
			conn.lpush(format!("queues:{}", msg.queue), msg.task_json)
				.await
				.map(|_: i64| ())
				.map_err(|e| anyhow::anyhow!(e))
		})
	}
}

impl Handler<GetQueueLength> for QueueActor {
	type Result = ResponseFuture<Result<usize, anyhow::Error>>;

	fn handle(&mut self, msg: GetQueueLength, _ctx: &mut Self::Context) -> Self::Result {
		let pool = self.redis_pool.clone();
		Box::pin(async move {
			let mut conn = pool.get().await?;
			
			let len: usize = conn.llen(format!("queues:{}", msg.queue))
				.await
				.map_err(|e| anyhow::anyhow!(e))?;
			
			Ok(len)
		})
	}
}

impl Handler<MoveFromRetry> for QueueActor {
	type Result = ResponseFuture<Result<(), anyhow::Error>>;

	fn handle(&mut self, msg: MoveFromRetry, _ctx: &mut Self::Context) -> Self::Result {
		let pool = self.redis_pool.clone();
		Box::pin(async move {
			let mut conn = pool.get().await?;
			
			conn.lpush(format!("queues:{}", msg.queue), msg.task_json)
				.await
				.map(|_: i64| ())
				.map_err(|e| anyhow::anyhow!(e))
		})
	}
}

impl Handler<Pop> for QueueActor {
	type Result = ResponseFuture<Result<Option<Task>, anyhow::Error>>;

	fn handle(&mut self, msg: Pop, _ctx: &mut Self::Context) -> Self::Result {
		let pool = self.redis_pool.clone();
		Box::pin(async move {
			let mut conn = pool.get().await?;

			// pop from the right (RPOP) so that LPUSH + RPOP behaves like a FIFO queue
			let queue_key = format!("queues:{}", msg.queue);
			let res: Option<String> = conn.rpop(&queue_key, None)
				.await
				.map_err(|e| anyhow::anyhow!(e))?;
			
			match res {
				Some(s) => {
					let task: Task = serde_json::from_str(&s)
						.map_err(|e| anyhow::anyhow!(e))?;
					Ok(Some(task))
				}
				None => Ok(None),
			}
		})
	}
}
