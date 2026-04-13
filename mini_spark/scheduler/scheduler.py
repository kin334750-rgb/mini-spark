"""DAG Scheduler for task dependency resolution and execution order optimization"""

import logging
import time
from typing import Any, Callable, Dict, List, Optional, Set
from collections import defaultdict
import uuid

from mini_spark.core.models import DAG, Task, TaskType, Stage

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class DAGScheduler:
    """
    DAG Scheduler for Mini Spark
    Handles task dependency resolution, topological sorting, and execution scheduling
    """
    
    def __init__(self, max_retries: int = 3, retry_delay: float = 1.0):
        self.dag = DAG()
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self.task_results: Dict[str, Any] = {}
        self.task_callbacks: Dict[str, List[Callable]] = defaultdict(list)
        self._execution_order: List[str] = []
        self._failed_tasks: Set[str] = set()
        
    def submit_task(self, task: Task) -> str:
        """Submit a task to the DAG"""
        self.dag.add_task(task)
        logger.info(f"Task {task.task_id} submitted of type {task.task_type}")
        return task.task_id
    
    def add_dependency(self, parent_id: str, child_id: str) -> None:
        """Add dependency between tasks"""
        if parent_id not in self.dag.tasks:
            raise ValueError(f"Parent task {parent_id} not found")
        if child_id not in self.dag.tasks:
            raise ValueError(f"Child task {child_id} not found")
        
        self.dag.add_edge(parent_id, child_id)
        self.dag.tasks[child_id].deps.append(parent_id)
        logger.debug(f"Added dependency: {parent_id} -> {child_id}")
    
    def compute_execution_order(self) -> List[List[str]]:
        """
        Compute optimal execution order using topological sort
        Groups tasks that can run in parallel
        """
        try:
            stages = self.dag.topological_sort()
            self._execution_order = stages
            logger.info(f"Computed execution order: {len(stages)} stages")
            for i, stage in enumerate(stages):
                logger.debug(f"Stage {i}: {len(stage)} tasks")
            return stages
        except ValueError as e:
            logger.error(f"Failed to compute execution order: {e}")
            raise
    
    def get_ready_tasks(self, completed: Set[str]) -> List[Task]:
        """Get tasks that are ready to execute based on completed tasks"""
        ready = []
        for task_id, task in self.dag.tasks.items():
            if task.status == "pending" and task_id not in self._failed_tasks:
                deps_satisfied = all(dep_id in completed for dep_id in task.deps)
                if deps_satisfied:
                    ready.append(task)
        return ready
    
    def register_callback(self, task_id: str, callback: Callable) -> None:
        """Register callback to be called when task completes"""
        self.task_callbacks[task_id].append(callback)
    
    def mark_task_completed(self, task_id: str, result: Any) -> None:
        """Mark task as completed and store result"""
        if task_id in self.dag.tasks:
            self.dag.tasks[task_id].status = "completed"
            self.dag.tasks[task_id].result = result
            self.task_results[task_id] = result
            
            for callback in self.task_callbacks.get(task_id, []):
                try:
                    callback(result)
                except Exception as e:
                    logger.warning(f"Callback error for task {task_id}: {e}")
            
            logger.info(f"Task {task_id} completed successfully")
    
    def mark_task_failed(self, task_id: str, error: str) -> None:
        """Mark task as failed"""
        if task_id in self.dag.tasks:
            task = self.dag.tasks[task_id]
            task.error = error
            task.attempt += 1
            
            if task.attempt < self.max_retries:
                task.status = "pending"
                logger.warning(f"Task {task_id} failed, attempt {task.attempt}/{self.max_retries}, will retry")
            else:
                task.status = "failed"
                self._failed_tasks.add(task_id)
                logger.error(f"Task {task_id} failed after {task.attempt} attempts: {error}")
    
    def reset(self) -> None:
        """Reset scheduler state"""
        self.dag = DAG()
        self.task_results.clear()
        self.task_callbacks.clear()
        self._execution_order.clear()
        self._failed_tasks.clear()
    
    def get_task_status(self, task_id: str) -> str:
        """Get task status"""
        if task_id in self.dag.tasks:
            return self.dag.tasks[task_id].status
        return "not_found"
    
    def get_task_result(self, task_id: str) -> Any:
        """Get task result"""
        return self.task_results.get(task_id)
    
    def visualize(self) -> str:
        """Generate visualization of DAG"""
        lines = ["DAG Structure:", "=" * 50]
        
        for task_id, task in self.dag.tasks.items():
            deps = ", ".join(task.deps) if task.deps else "none"
            lines.append(f"Task {task_id[:8]}... [{task.task_type.value}] deps: {deps} status: {task.status}")
        
        return "\n".join(lines)


class TaskScheduler:
    """
    Task Scheduler that orchestrates task execution
    Coordinates between DAG scheduler and worker pool
    """
    
    def __init__(self, scheduler: DAGScheduler, worker_pool: 'WorkerPool'):
        self.dag_scheduler = scheduler
        self.worker_pool = worker_pool
        self.completed_tasks: Set[str] = set()
        self.running_tasks: Dict[str, Task] = {}
    
    def schedule(self) -> None:
        """Schedule ready tasks to worker pool"""
        ready_tasks = self.dag_scheduler.get_ready_tasks(self.completed_tasks)
        
        for task in ready_tasks:
            if task.task_id not in self.running_tasks:
                logger.info(f"Scheduling task {task.task_id}")
                self.running_tasks[task.task_id] = task
                task.status = "running"
                self.worker_pool.submit_task(task, self._on_task_complete)
    
    def _on_task_complete(self, task_id: str, result: Any, error: Optional[str] = None) -> None:
        """Callback when task completes"""
        if error:
            self.dag_scheduler.mark_task_failed(task_id, error)
            self.running_tasks.pop(task_id, None)
        else:
            self.dag_scheduler.mark_task_completed(task_id, result)
            self.completed_tasks.add(task_id)
            self.running_tasks.pop(task_id, None)
        
        self.schedule()
    
    def wait_for_completion(self, timeout: float = 300.0) -> bool:
        """Wait for all tasks to complete"""
        start_time = time.time()
        
        while True:
            if len(self.completed_tasks) >= len(self.dag_scheduler.dag.tasks):
                return True
            
            if self.dag_scheduler._failed_tasks:
                logger.error("Task execution failed")
                return False
            
            if time.time() - start_time > timeout:
                logger.error("Task execution timeout")
                return False
            
            time.sleep(0.1)
    
    def get_results(self) -> Dict[str, Any]:
        """Get all task results"""
        return self.dag_scheduler.task_results.copy()


class WorkerPool:
    """
    Worker pool for task execution
    Manages worker processes and task distribution
    """
    
    def __init__(self, num_workers: int = 4):
        self.num_workers = num_workers
        self.workers: List[Any] = []
        self.task_queue: Any = None
        self.result_queue: Any = None
    
    def submit_task(self, task: Task, callback: Callable) -> None:
        """Submit task to worker pool"""
        pass
    
    def shutdown(self) -> None:
        """Shutdown worker pool"""
        pass


def create_task(task_type: TaskType, func: Optional[Callable] = None, 
                partitions: List[Any] = None, deps: List[str] = None) -> Task:
    """Factory function to create tasks"""
    return Task(
        task_id=str(uuid.uuid4()),
        task_type=task_type,
        func=func,
        partitions=partitions or [],
        deps=deps or []
    )