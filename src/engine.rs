use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use crate::workflow::{TaskStatus, Workflow};

/// Overall status of a workflow execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowStatus {
    Pending,
    Running,
    Completed,
    Partial,
    Failed,
    Cancelled,
}

/// Result of a single task execution.
#[derive(Debug, Clone)]
pub struct TaskResult {
    pub task_id: String,
    pub status: TaskStatus,
    pub output: String,
    pub duration_ms: u64,
    pub retries_used: u32,
}

/// Result of a full workflow execution.
#[derive(Debug, Clone)]
pub struct WorkflowResult {
    pub workflow_id: String,
    pub status: WorkflowStatus,
    pub task_results: HashMap<String, TaskResult>,
    pub duration_ms: u64,
}

/// Engine that executes workflow DAGs.
pub struct WorkflowEngine {
    cancelled: Arc<AtomicBool>,
    status: WorkflowStatus,
}

impl WorkflowEngine {
    pub fn new() -> Self {
        WorkflowEngine {
            cancelled: Arc::new(AtomicBool::new(false)),
            status: WorkflowStatus::Pending,
        }
    }

    pub fn status(&self) -> &WorkflowStatus {
        &self.status
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    /// Execute a single task by ID from a workflow.
    pub fn execute_task(&self, workflow: &Workflow, task_id: &str) -> Result<TaskResult, String> {
        let task = workflow.tasks().get(task_id)
            .ok_or_else(|| format!("Task not found: {}", task_id))?;

        let start = Instant::now();
        let max_retries = task.retry_policy.as_ref().map(|p| p.max_retries).unwrap_or(0);
        let backoff_ms = task.retry_policy.as_ref().map(|p| p.backoff_ms).unwrap_or(0);
        let mut retries_used = 0u32;

        loop {
            match (task.action)() {
                Ok(output) => {
                    return Ok(TaskResult {
                        task_id: task_id.to_string(),
                        status: TaskStatus::Completed,
                        output,
                        duration_ms: start.elapsed().as_millis() as u64,
                        retries_used,
                    });
                }
                Err(e) => {
                    if retries_used < max_retries {
                        retries_used += 1;
                        if backoff_ms > 0 {
                            thread::sleep(Duration::from_millis(backoff_ms));
                        }
                    } else {
                        return Ok(TaskResult {
                            task_id: task_id.to_string(),
                            status: TaskStatus::Failed,
                            output: e,
                            duration_ms: start.elapsed().as_millis() as u64,
                            retries_used,
                        });
                    }
                }
            }
        }
    }

    /// Execute all tasks in a workflow in dependency order.
    pub fn execute(&mut self, workflow: &Workflow) -> WorkflowResult {
        let start = Instant::now();
        self.status = WorkflowStatus::Running;


        let order = workflow.execution_order();
        let mut results: HashMap<String, TaskResult> = HashMap::new();
        let mut task_statuses: HashMap<String, TaskStatus> = HashMap::new();

        for task_id in &order {
            if self.is_cancelled() {
                task_statuses.insert(task_id.clone(), TaskStatus::Skipped);
                results.insert(task_id.clone(), TaskResult {
                    task_id: task_id.clone(),
                    status: TaskStatus::Skipped,
                    output: "cancelled".to_string(),
                    duration_ms: 0,
                    retries_used: 0,
                });
                continue;
            }

            let task = workflow.tasks().get(task_id).unwrap();

            // Check if any dependency failed or was skipped
            let dep_failed = task.dependencies.iter().any(|dep| {
                matches!(task_statuses.get(dep.as_str()), Some(TaskStatus::Failed) | Some(TaskStatus::Skipped))
            });

            if dep_failed {
                task_statuses.insert(task_id.clone(), TaskStatus::Skipped);
                results.insert(task_id.clone(), TaskResult {
                    task_id: task_id.clone(),
                    status: TaskStatus::Skipped,
                    output: "dependency failed".to_string(),
                    duration_ms: 0,
                    retries_used: 0,
                });
                continue;
            }

            let result = self.execute_task(workflow, task_id).unwrap();
            task_statuses.insert(task_id.clone(), result.status.clone());
            results.insert(task_id.clone(), result);
        }

        let duration_ms = start.elapsed().as_millis() as u64;

        // Determine overall status
        let has_failed = task_statuses.values().any(|s| matches!(s, TaskStatus::Failed));
        let has_skipped = task_statuses.values().any(|s| matches!(s, TaskStatus::Skipped));
        let all_completed = task_statuses.values().all(|s| matches!(s, TaskStatus::Completed));

        let status = if self.is_cancelled() {
            WorkflowStatus::Cancelled
        } else if results.is_empty() && order.is_empty() {
            WorkflowStatus::Completed
        } else if all_completed {
            WorkflowStatus::Completed
        } else if has_failed {
            WorkflowStatus::Failed
        } else if has_skipped {
            WorkflowStatus::Partial
        } else {
            WorkflowStatus::Failed
        };

        self.status = status.clone();

        WorkflowResult {
            workflow_id: workflow.id().to_string(),
            status,
            task_results: results,
            duration_ms,
        }
    }
}
