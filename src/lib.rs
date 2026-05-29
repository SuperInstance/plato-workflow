mod engine;
mod workflow;

pub use engine::{WorkflowEngine, WorkflowResult, WorkflowStatus, TaskResult};
pub use workflow::{Workflow, WorkflowBuilder, Task, TaskStatus, RetryPolicy};

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use std::sync::atomic::{AtomicUsize, Ordering};

    // Helper action that always succeeds
    fn ok_action() -> Box<dyn Fn() -> Result<String, String> + Send + Sync> {
        Box::new(|| Ok("done".to_string()))
    }

    // Helper action that always fails
    fn fail_action() -> Box<dyn Fn() -> Result<String, String> + Send + Sync> {
        Box::new(|| Err("task failed".to_string()))
    }

    // Action that fails N times then succeeds
    fn fail_then_ok_action(fails: usize) -> Box<dyn Fn() -> Result<String, String> + Send + Sync> {
        let counter = Arc::new(AtomicUsize::new(0));
        Box::new(move || {
            let n = counter.fetch_add(1, Ordering::SeqCst);
            if n < fails {
                Err(format!("attempt {} failed", n))
            } else {
                Ok("finally done".to_string())
            }
        })
    }

    #[test]
    fn build_simple_workflow() {
        let workflow = WorkflowBuilder::new("deploy-agent")
            .add_task("fetch", "Fetch data", ok_action())
            .add_task("process", "Process data", ok_action())
            .add_dependency("process", &["fetch"])
            .build()
            .unwrap();
        assert_eq!(workflow.id(), "deploy-agent");
        assert_eq!(workflow.tasks().len(), 2);
    }

    #[test]
    fn execute_in_dependency_order() {
        let order = Arc::new(Mutex::new(Vec::new()));
        let o1 = order.clone();
        let o2 = order.clone();
        let o3 = order.clone();

        let workflow = WorkflowBuilder::new("ordered")
            .add_task("a", "Task A", Box::new(move || { o1.lock().unwrap().push("a"); Ok("a".into()) }))
            .add_task("b", "Task B", Box::new(move || { o2.lock().unwrap().push("b"); Ok("b".into()) }))
            .add_dependency("b", &["a"])
            .add_task("c", "Task C", Box::new(move || { o3.lock().unwrap().push("c"); Ok("c".into()) }))
            .add_dependency("c", &["b"])
            .build()
            .unwrap();

        let mut engine = WorkflowEngine::new();
        let result = engine.execute(&workflow);
        assert_eq!(result.status, WorkflowStatus::Completed);
        let order = order.lock().unwrap();
        assert_eq!(*order, vec!["a", "b", "c"]);
    }

    #[test]
    fn detect_cycle_and_reject() {
        let result = WorkflowBuilder::new("cyclic")
            .add_task("a", "A", ok_action())
            .add_task("b", "B", ok_action())
            .add_dependency("a", &["b"])
            .add_dependency("b", &["a"])
            .build();
        assert!(result.is_err());
        match result {
            Err(e) => assert!(e.contains("cycle") || e.contains("Cycle"), "Expected cycle error, got: {}", e),
            Ok(_) => panic!("Should have rejected cyclic workflow"),
        }
    }

    #[test]
    fn task_failure_marks_dependents_as_skipped() {
        let workflow = WorkflowBuilder::new("fail-chain")
            .add_task("a", "Task A", fail_action())
            .add_task("b", "Task B", ok_action())
            .add_dependency("b", &["a"])
            .build()
            .unwrap();

        let mut engine = WorkflowEngine::new();
        let result = engine.execute(&workflow);
        assert_eq!(result.status, WorkflowStatus::Failed);
        assert_eq!(result.task_results.get("a").unwrap().status, TaskStatus::Failed);
        assert_eq!(result.task_results.get("b").unwrap().status, TaskStatus::Skipped);
    }

    #[test]
    fn retry_policy_retries_failed_tasks() {
        let workflow = WorkflowBuilder::new("retry-ok")
            .add_task("flaky", "Flaky task", fail_then_ok_action(2))
            .retry_policy("flaky", 3, 10)
            .build()
            .unwrap();

        let mut engine = WorkflowEngine::new();
        let result = engine.execute(&workflow);
        assert_eq!(result.status, WorkflowStatus::Completed);
        let tr = result.task_results.get("flaky").unwrap();
        assert_eq!(tr.status, TaskStatus::Completed);
        assert_eq!(tr.retries_used, 2);
    }

    #[test]
    fn retry_policy_gives_up_after_max_retries() {
        let workflow = WorkflowBuilder::new("retry-fail")
            .add_task("always-fail", "Always fails", fail_action())
            .retry_policy("always-fail", 2, 10)
            .build()
            .unwrap();

        let mut engine = WorkflowEngine::new();
        let result = engine.execute(&workflow);
        assert_eq!(result.status, WorkflowStatus::Failed);
        let tr = result.task_results.get("always-fail").unwrap();
        assert_eq!(tr.status, TaskStatus::Failed);
        assert_eq!(tr.retries_used, 2);
    }

    #[test]
    fn parallel_tasks_execute_when_deps_satisfied() {
        let order = Arc::new(Mutex::new(Vec::new()));
        let o1 = order.clone();
        let o2 = order.clone();
        let o3 = order.clone();

        let workflow = WorkflowBuilder::new("parallel")
            .add_task("root", "Root", Box::new(move || { o1.lock().unwrap().push("root"); Ok("r".into()) }))
            .add_task("left", "Left", Box::new(move || { o2.lock().unwrap().push("left"); Ok("l".into()) }))
            .add_task("right", "Right", Box::new(move || { o3.lock().unwrap().push("right"); Ok("ri".into()) }))
            .add_dependency("left", &["root"])
            .add_dependency("right", &["root"])
            .build()
            .unwrap();

        let mut engine = WorkflowEngine::new();
        let result = engine.execute(&workflow);
        assert_eq!(result.status, WorkflowStatus::Completed);
        // root must be first, left and right can be in any order
        let order = order.lock().unwrap();
        assert_eq!(order[0], "root");
        assert!(order.contains(&"left"));
        assert!(order.contains(&"right"));
    }

    #[test]
    fn workflow_status_tracking() {
        let workflow = WorkflowBuilder::new("track")
            .add_task("a", "A", ok_action())
            .build()
            .unwrap();

        let mut engine = WorkflowEngine::new();
        assert_eq!(*engine.status(), WorkflowStatus::Pending);
        let result = engine.execute(&workflow);
        assert_eq!(*engine.status(), result.status);
    }

    #[test]
    fn cancel_stops_execution() {
        let workflow = WorkflowBuilder::new("cancel")
            .add_task("a", "A", ok_action())
            .add_task("b", "B", ok_action())
            .add_dependency("b", &["a"])
            .build()
            .unwrap();

        let mut engine = WorkflowEngine::new();
        engine.cancel();
        let result = engine.execute(&workflow);
        // After cancel, engine should not fully execute
        assert_ne!(result.status, WorkflowStatus::Completed);
    }

    #[test]
    fn empty_workflow_executes_immediately() {
        let workflow = WorkflowBuilder::new("empty").build().unwrap();
        let mut engine = WorkflowEngine::new();
        let result = engine.execute(&workflow);
        assert_eq!(result.status, WorkflowStatus::Completed);
        assert!(result.task_results.is_empty());
    }

    #[test]
    fn single_task_workflow() {
        let workflow = WorkflowBuilder::new("single")
            .add_task("only", "Only task", ok_action())
            .build()
            .unwrap();

        let mut engine = WorkflowEngine::new();
        let result = engine.execute(&workflow);
        assert_eq!(result.status, WorkflowStatus::Completed);
        assert_eq!(result.task_results.len(), 1);
        assert_eq!(result.task_results.get("only").unwrap().status, TaskStatus::Completed);
    }

    #[test]
    fn builder_rejects_duplicate_task_ids() {
        let result = WorkflowBuilder::new("dup")
            .add_task("a", "First A", ok_action())
            .add_task("a", "Second A", ok_action())
            .build();
        assert!(result.is_err());
        match result {
            Err(e) => assert!(e.contains("duplicate") || e.contains("Duplicate"), "Expected duplicate error, got: {}", e),
            Ok(_) => panic!("Should have rejected duplicate task ID"),
        }
    }

    #[test]
    fn execute_single_task() {
        let workflow = WorkflowBuilder::new("single-exec")
            .add_task("a", "Task A", ok_action())
            .add_task("b", "Task B", ok_action())
            .add_dependency("b", &["a"])
            .build()
            .unwrap();

        let mut engine = WorkflowEngine::new();
        let result = engine.execute_task(&workflow, "a").unwrap();
        assert_eq!(result.status, TaskStatus::Completed);
    }
}
