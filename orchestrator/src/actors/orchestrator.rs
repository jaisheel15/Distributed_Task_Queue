use actix::prelude::*;

use crate::actors::queue_actor::{QueueActor, EnqueueTask, GetQueueLength};
use crate::actors::retry_actor::{RetryActor, AddRetryTask, ProcessRetryQueue};
use crate::models::task::Task;

pub struct OrchestratorActor {
	pub queue_actor: Addr<QueueActor>,
	pub retry_actor: Addr<RetryActor>,
}

impl OrchestratorActor {
	pub fn new(queue_actor: Addr<QueueActor>, retry_actor: Addr<RetryActor>) -> Self {
		Self {
			queue_actor,
			retry_actor,
		}
	}
}

/// Message to enqueue a task through the orchestrator
#[derive(Message)]
#[rtype(result = "Result<(), anyhow::Error>")]
pub struct EnqueueTaskRequest {
	pub task: Task,
}

/// Message to schedule a task for retry
#[derive(Message)]
#[rtype(result = "Result<(), anyhow::Error>")]
pub struct ScheduleRetry {
	pub task: Task,
	pub retry_after_ms: u64,
}

/// Message to get queue metrics
#[derive(Message)]
#[rtype(result = "Result<QueueMetrics, anyhow::Error>")]
pub struct GetMetrics {
	pub queue: String,
}

/// Queue metrics response
pub struct QueueMetrics {
	pub queue_name: String,
	pub queue_length: usize,
}

impl Actor for OrchestratorActor {
	type Context = Context<Self>;
}

impl Handler<EnqueueTaskRequest> for OrchestratorActor {
	type Result = ResponseFuture<Result<(), anyhow::Error>>;

	fn handle(&mut self, msg: EnqueueTaskRequest, _ctx: &mut Self::Context) -> Self::Result {
		let queue_actor = self.queue_actor.clone();
		Box::pin(async move {
			// Serialize task to JSON
			let task_json = serde_json::to_string(&msg.task)
				.map_err(|e| anyhow::anyhow!("Failed to serialize task: {}", e))?;

			// Forward to QueueActor
			queue_actor
				.send(EnqueueTask {
					queue: msg.task.queue.clone(),
					task_json,
				})
				.await??;

			Ok(())
		})
	}
}

impl Handler<ScheduleRetry> for OrchestratorActor {
	type Result = ResponseFuture<Result<(), anyhow::Error>>;

	fn handle(&mut self, msg: ScheduleRetry, _ctx: &mut Self::Context) -> Self::Result {
		let retry_actor = self.retry_actor.clone();
		Box::pin(async move {
			// Serialize task to JSON
			let task_json = serde_json::to_string(&msg.task)
				.map_err(|e| anyhow::anyhow!("Failed to serialize task: {}", e))?;

			// Calculate retry timestamp
			let now_ms = chrono::Utc::now().timestamp_millis();
			let next_ts = now_ms + msg.retry_after_ms as i64;

			// Forward to RetryActor
			retry_actor
				.send(AddRetryTask {
					queue: msg.task.queue.clone(),
					task_json,
					next_ts,
				})
				.await??;

			Ok(())
		})
	}
}

impl Handler<GetMetrics> for OrchestratorActor {
	type Result = ResponseFuture<Result<QueueMetrics, anyhow::Error>>;

	fn handle(&mut self, msg: GetMetrics, _ctx: &mut Self::Context) -> Self::Result {
		let queue_actor = self.queue_actor.clone();
		let queue_name = msg.queue.clone();
		
		Box::pin(async move {
			// Get queue length from QueueActor
			let queue_length = queue_actor
				.send(GetQueueLength {
					queue: msg.queue,
				})
				.await??;

			Ok(QueueMetrics {
				queue_name,
				queue_length,
			})
		})
	}
}

/// Message to trigger retry queue processing
#[derive(Message)]
#[rtype(result = "Result<usize, anyhow::Error>")]
pub struct TriggerRetryProcessing {
	pub queue: String,
}

impl Handler<TriggerRetryProcessing> for OrchestratorActor {
	type Result = ResponseFuture<Result<usize, anyhow::Error>>;

	fn handle(&mut self, msg: TriggerRetryProcessing, _ctx: &mut Self::Context) -> Self::Result {
		let retry_actor = self.retry_actor.clone();
		
		Box::pin(async move {
			// Trigger retry processing
			let processed_count = retry_actor
				.send(ProcessRetryQueue {
					queue: msg.queue,
				})
				.await??;

			Ok(processed_count)
		})
	}
}
