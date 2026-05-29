use std::collections::{HashMap, HashSet};

/// Status of an individual task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskStatus {
    Pending,
    Running,
    Completed,
    Failed,
    Skipped,
}

/// Retry policy for a task.
#[derive(Debug, Clone)]
pub struct RetryPolicy {
    pub max_retries: u32,
    pub backoff_ms: u64,
}

/// A unit of work in a workflow.
pub struct Task {
    id: String,
    name: String,
    pub(crate) action: Box<dyn Fn() -> Result<String, String> + Send + Sync>,
    status: TaskStatus,
    pub(crate) dependencies: Vec<String>,
    pub(crate) retry_policy: Option<RetryPolicy>,
}

impl Task {
    pub fn id(&self) -> &str { &self.id }
    pub fn name(&self) -> &str { &self.name }
    pub fn status(&self) -> &TaskStatus { &self.status }
    pub fn dependencies(&self) -> &[String] { &self.dependencies }
}

/// A DAG of tasks with dependencies.
pub struct Workflow {
    id: String,
    tasks: HashMap<String, Task>,
    /// Maps task_id -> list of task_ids that depend on it
    dependents: HashMap<String, Vec<String>>,
    /// Maps task_id -> list of task_ids it depends on
    dependency_map: HashMap<String, Vec<String>>,
}

impl Workflow {
    pub fn id(&self) -> &str { &self.id }
    pub fn tasks(&self) -> &HashMap<String, Task> { &self.tasks }

    /// Get execution order via topological sort. Returns ordered task IDs.
    pub fn execution_order(&self) -> Vec<String> {
        let mut in_degree: HashMap<&str, usize> = HashMap::new();
        for id in self.tasks.keys() {
            in_degree.insert(id.as_str(), 0);
        }
        // in_degree = number of dependencies each task has
        for (id, deps) in &self.dependency_map {
            in_degree.insert(id.as_str(), deps.len());
        }

        let mut queue: Vec<&str> = in_degree.iter()
            .filter(|(_, deg)| **deg == 0)
            .map(|(id, _)| *id)
            .collect();

        let mut result = Vec::new();
        while let Some(id) = queue.pop() {
            result.push(id.to_string());
            if let Some(deps) = self.dependents.get(id) {
                for dep_id in deps {
                    if let Some(deg) = in_degree.get_mut(dep_id.as_str()) {
                        *deg -= 1;
                        if *deg == 0 {
                            queue.push(dep_id.as_str());
                        }
                    }
                }
            }
        }
        result
    }
}

/// Fluent builder for constructing workflows.
pub struct WorkflowBuilder {
    id: String,
    tasks: Vec<(String, String, Box<dyn Fn() -> Result<String, String> + Send + Sync>)>,
    dependencies: Vec<(String, Vec<String>)>,
    retry_policies: HashMap<String, RetryPolicy>,
}

impl WorkflowBuilder {
    pub fn new(id: &str) -> Self {
        WorkflowBuilder {
            id: id.to_string(),
            tasks: Vec::new(),
            dependencies: Vec::new(),
            retry_policies: HashMap::new(),
        }
    }

    pub fn add_task(mut self, id: &str, name: &str, action: Box<dyn Fn() -> Result<String, String> + Send + Sync>) -> Self {
        self.tasks.push((id.to_string(), name.to_string(), action));
        self
    }

    pub fn add_dependency(mut self, task_id: &str, depends_on: &[&str]) -> Self {
        self.dependencies.push((task_id.to_string(), depends_on.iter().map(|s| s.to_string()).collect()));
        self
    }

    pub fn retry_policy(mut self, task_id: &str, max_retries: u32, backoff_ms: u64) -> Self {
        self.retry_policies.insert(task_id.to_string(), RetryPolicy { max_retries, backoff_ms });
        self
    }

    pub fn build(self) -> Result<Workflow, String> {
        let mut task_map: HashMap<String, Task> = HashMap::new();
        let mut dependency_map: HashMap<String, Vec<String>> = HashMap::new();
        let mut dependents: HashMap<String, Vec<String>> = HashMap::new();

        // Create tasks, checking for duplicates
        for (id, name, action) in self.tasks {
            if task_map.contains_key(&id) {
                return Err(format!("Duplicate task ID: {}", id));
            }
            dependency_map.entry(id.clone()).or_default();
            dependents.entry(id.clone()).or_default();
            task_map.insert(id.clone(), Task {
                id: id.clone(),
                name,
                action,
                status: TaskStatus::Pending,
                dependencies: Vec::new(),
                retry_policy: self.retry_policies.get(&id).cloned(),
            });
        }

        // Apply dependencies
        for (task_id, deps) in &self.dependencies {
            if !task_map.contains_key(task_id) {
                return Err(format!("Unknown task ID in dependency: {}", task_id));
            }
            for dep in deps {
                if !task_map.contains_key(dep) {
                    return Err(format!("Unknown dependency task ID: {}", dep));
                }
                dependents.entry(dep.clone()).or_default().push(task_id.clone());
            }
            if let Some(task) = task_map.get_mut(task_id) {
                task.dependencies = deps.clone();
            }
            dependency_map.insert(task_id.clone(), deps.clone());
        }

        // Cycle detection using DFS
        let mut visited: HashSet<String> = HashSet::new();
        let mut in_stack: HashSet<String> = HashSet::new();

        fn has_cycle(
            id: &str,
            dep_map: &HashMap<String, Vec<String>>,
            visited: &mut HashSet<String>,
            in_stack: &mut HashSet<String>,
        ) -> bool {
            if in_stack.contains(id) {
                return true;
            }
            if visited.contains(id) {
                return false;
            }
            visited.insert(id.to_string());
            in_stack.insert(id.to_string());
            if let Some(deps) = dep_map.get(id) {
                for dep in deps {
                    if has_cycle(dep, dep_map, visited, in_stack) {
                        return true;
                    }
                }
            }
            in_stack.remove(id);
            false
        }

        for id in task_map.keys() {
            if has_cycle(id, &dependency_map, &mut visited, &mut in_stack) {
                return Err("Cycle detected in workflow".to_string());
            }
        }

        Ok(Workflow {
            id: self.id,
            tasks: task_map,
            dependents,
            dependency_map,
        })
    }
}
