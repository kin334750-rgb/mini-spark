"""Fault tolerance mechanism - retry and rescheduling"""

import logging
import time
import threading
from typing import Any, Callable, Dict, List, Optional, Set
from dataclasses import dataclass, field
from enum import Enum
import uuid
import traceback

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class FailureType(Enum):
    """Types of failures"""
    WORKER_CRASH = "worker_crash"
    TASK_EXECUTION_ERROR = "task_execution_error"
    TIMEOUT = "timeout"
    RESOURCE_ERROR = "resource_error"


@dataclass
class TaskRetryInfo:
    """Information about task retry"""
    task_id: str
    attempt: int
    max_attempts: int
    last_error: str
    last_failure_type: FailureType
    start_time: float
    end_time: Optional[float] = None
    
    def should_retry(self) -> bool:
        return self.attempt < self.max_attempts
    
    def retry_delay(self, base_delay: float = 1.0) -> float:
        """Exponential backoff delay"""
        return base_delay * (2 ** (self.attempt - 1))


@dataclass
class FailureRecord:
    """Record of task failure"""
    task_id: str
    failure_type: FailureType
    error_message: str
    timestamp: float
    stack_trace: str
    worker_id: Optional[str] = None


class RetryPolicy:
    """
    Retry policy configuration
    """
    
    def __init__(self, max_attempts: int = 3, base_delay: float = 1.0, 
                 max_delay: float = 60.0, exponential_backoff: bool = True,
                 jitter: bool = True):
        self.max_attempts = max_attempts
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.exponential_backoff = exponential_backoff
        self.jitter = jitter
    
    def get_delay(self, attempt: int) -> float:
        """Calculate delay before next retry"""
        if self.exponential_backoff:
            delay = self.base_delay * (2 ** (attempt - 1))
        else:
            delay = self.base_delay
        
        delay = min(delay, self.max_delay)
        
        if self.jitter:
            import random
            delay = delay * (0.5 + random.random() * 0.5)
        
        return delay
    
    def should_retry(self, attempt: int, error: Exception) -> bool:
        """Determine if task should be retried"""
        if attempt >= self.max_attempts:
            return False
        
        if isinstance(error, (MemoryError, KeyboardInterrupt)):
            return False
        
        return True


class TaskFailureManager:
    """
    Manages task failures and retry logic
    """
    
    def __init__(self, retry_policy: RetryPolicy):
        self.retry_policy = retry_policy
        self.failed_tasks: Dict[str, TaskRetryInfo] = {}
        self.failure_history: List[FailureRecord] = []
        self.failed_workers: Set[str] = set()
        self.lock = threading.Lock()
        
        self.stats = {
            "total_failures": 0,
            "successful_retries": 0,
            "permanent_failures": 0,
        }
    
    def record_failure(self, task_id: str, error: Exception, 
                       failure_type: FailureType = FailureType.TASK_EXECUTION_ERROR,
                       worker_id: Optional[str] = None) -> bool:
        """Record task failure and determine if retry needed"""
        with self.lock:
            self.stats["total_failures"] += 1
            
            if task_id not in self.failed_tasks:
                self.failed_tasks[task_id] = TaskRetryInfo(
                    task_id=task_id,
                    attempt=1,
                    max_attempts=self.retry_policy.max_attempts,
                    last_error=str(error),
                    last_failure_type=failure_type,
                    start_time=time.time()
                )
            else:
                retry_info = self.failed_tasks[task_id]
                retry_info.attempt += 1
                retry_info.last_error = str(error)
                retry_info.last_failure_type = failure_type
            
            failure_record = FailureRecord(
                task_id=task_id,
                failure_type=failure_type,
                error_message=str(error),
                timestamp=time.time(),
                stack_trace=traceback.format_exc(),
                worker_id=worker_id
            )
            self.failure_history.append(failure_record)
            
            should_retry = self.retry_policy.should_retry(
                self.failed_tasks[task_id].attempt, error
            )
            
            if not should_retry:
                self.stats["permanent_failures"] += 1
                logger.error(f"Task {task_id} permanently failed after {self.failed_tasks[task_id].attempt} attempts")
            else:
                logger.warning(f"Task {task_id} will be retried (attempt {self.failed_tasks[task_id].attempt}/{self.retry_policy.max_attempts})")
            
            return should_retry
    
    def get_retry_info(self, task_id: str) -> Optional[TaskRetryInfo]:
        """Get retry info for task"""
        return self.failed_tasks.get(task_id)
    
    def mark_retry_success(self, task_id: str) -> None:
        """Mark task retry as successful"""
        with self.lock:
            if task_id in self.failed_tasks:
                self.stats["successful_retries"] += 1
                self.failed_tasks[task_id].end_time = time.time()
                logger.info(f"Task {task_id} succeeded after retry")
    
    def get_next_retry_time(self, task_id: str) -> Optional[float]:
        """Get time when task should be retried"""
        if task_id not in self.failed_tasks:
            return None
        
        retry_info = self.failed_tasks[task_id]
        if not retry_info.should_retry():
            return None
        
        delay = self.retry_policy.get_delay(retry_info.attempt)
        return retry_info.start_time + delay
    
    def register_worker_failure(self, worker_id: str) -> None:
        """Register worker failure"""
        with self.lock:
            self.failed_workers.add(worker_id)
            logger.warning(f"Worker {worker_id} marked as failed")
    
    def is_worker_available(self, worker_id: str) -> bool:
        """Check if worker is available"""
        return worker_id not in self.failed_workers
    
    def get_stats(self) -> Dict[str, Any]:
        """Get failure statistics"""
        return self.stats.copy()


class TaskRescheduler:
    """
    Handles task rescheduling after failures
    """
    
    def __init__(self, failure_manager: TaskFailureManager):
        self.failure_manager = failure_manager
        self.pending_reschedules: Dict[str, float] = {}
        self.reschedule_callbacks: Dict[str, List[Callable]] = {}
    
    def schedule_retry(self, task_id: str, callback: Callable) -> None:
        """Schedule task for retry"""
        retry_time = self.failure_manager.get_next_retry_time(task_id)
        
        if retry_time is None:
            logger.error(f"Cannot schedule retry for task {task_id}")
            return
        
        self.pending_reschedules[task_id] = retry_time
        
        if task_id not in self.reschedule_callbacks:
            self.reschedule_callbacks[task_id] = []
        self.reschedule_callbacks[task_id].append(callback)
        
        logger.info(f"Task {task_id} scheduled for retry at {retry_time}")
    
    def process_pending_retries(self) -> List[str]:
        """Process pending retries that are due"""
        current_time = time.time()
        due_tasks = []
        
        for task_id, retry_time in list(self.pending_reschedules.items()):
            if current_time >= retry_time:
                due_tasks.append(task_id)
                del self.pending_reschedules[task_id]
        
        for task_id in due_tasks:
            for callback in self.reschedule_callbacks.get(task_id, []):
                try:
                    callback(task_id)
                except Exception as e:
                    logger.error(f"Error in reschedule callback: {e}")
        
        return due_tasks
    
    def cancel_retry(self, task_id: str) -> None:
        """Cancel pending retry"""
        self.pending_reschedules.pop(task_id, None)
        self.reschedule_callbacks.pop(task_id, None)


class FaultToleranceManager:
    """
    Central fault tolerance manager
    Coordinates retry and rescheduling
    """
    
    def __init__(self, max_retries: int = 3, base_delay: float = 1.0):
        self.retry_policy = RetryPolicy(
            max_attempts=max_retries,
            base_delay=base_delay
        )
        self.failure_manager = TaskFailureManager(self.retry_policy)
        self.rescheduler = TaskRescheduler(self.failure_manager)
        
        self._monitor_thread: Optional[threading.Thread] = None
        self._running = False
    
    def start_monitoring(self) -> None:
        """Start background monitoring thread"""
        if self._running:
            return
        
        self._running = True
        self._monitor_thread = threading.Thread(target=self._monitor_loop, daemon=True)
        self._monitor_thread.start()
        logger.info("Fault tolerance monitoring started")
    
    def stop_monitoring(self) -> None:
        """Stop background monitoring"""
        self._running = False
        if self._monitor_thread:
            self._monitor_thread.join(timeout=5)
        logger.info("Fault tolerance monitoring stopped")
    
    def _monitor_loop(self) -> None:
        """Background monitoring loop"""
        while self._running:
            self.rescheduler.process_pending_retries()
            time.sleep(0.1)
    
    def handle_failure(self, task_id: str, error: Exception, 
                       worker_id: Optional[str] = None) -> bool:
        """Handle task failure"""
        failure_type = self._classify_failure(error, worker_id)
        
        should_retry = self.failure_manager.record_failure(
            task_id, error, failure_type, worker_id
        )
        
        if should_retry:
            self.rescheduler.schedule_retry(task_id, lambda tid: self._on_retry(tid))
        
        return should_retry
    
    def _classify_failure(self, error: Exception, worker_id: Optional[str]) -> FailureType:
        """Classify failure type"""
        if worker_id and not self.failure_manager.is_worker_available(worker_id):
            return FailureType.WORKER_CRASH
        
        error_msg = str(error).lower()
        if "timeout" in error_msg:
            return FailureType.TIMEOUT
        elif "memory" in error_msg or "resource" in error_msg:
            return FailureType.RESOURCE_ERROR
        else:
            return FailureType.TASK_EXECUTION_ERROR
    
    def _on_retry(self, task_id: str) -> None:
        """Callback when task is retried"""
        logger.info(f"Retrying task {task_id}")
    
    def get_stats(self) -> Dict[str, Any]:
        """Get fault tolerance statistics"""
        return self.failure_manager.get_stats()
    
    def reset(self) -> None:
        """Reset fault tolerance state"""
        self.failure_manager.failed_tasks.clear()
        self.failure_manager.failure_history.clear()
        self.failure_manager.failed_workers.clear()
        self.pending_reschedules.clear()
        logger.info("Fault tolerance state reset")