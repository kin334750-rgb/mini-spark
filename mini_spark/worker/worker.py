"""Worker execution framework with threading for parallel task execution"""

import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Callable, Dict, List, Optional
from collections import defaultdict
import threading
import traceback

from mini_spark.core.models import Task, TaskType

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class WorkerPool:
    """
    Worker pool using thread pool for parallel task execution
    Manages data partitioning and task distribution
    """
    
    def __init__(self, num_workers: int = None):
        import multiprocessing as mp
        self.num_workers = num_workers or mp.cpu_count()
        self.executor = ThreadPoolExecutor(max_workers=self.num_workers)
        self._futures: Dict[Any, Any] = {}
        self._callbacks: Dict[str, List[Callable]] = defaultdict(list)
        self._lock = threading.Lock()
        logger.info(f"Worker pool created with {self.num_workers} workers")
    
    def submit_task(self, task: Task, callback: Optional[Callable] = None) -> None:
        """Submit task to worker pool"""
        if callback:
            self._callbacks[task.task_id].append(callback)
        
        def execute_and_wrap():
            results = []
            for partition_data in task.partitions:
                result = self._execute_task(task.task_type, task.func, partition_data)
                results.append(result)
            return results
        
        future = self.executor.submit(execute_and_wrap)
        self._futures[task.task_id] = future
        
        def handle_result(f):
            try:
                result = f.result()
                for cb in self._callbacks.get(task.task_id, []):
                    try:
                        cb(task.task_id, result, None)
                    except Exception as e:
                        logger.error(f"Callback error: {e}")
            except Exception as e:
                error_msg = f"{str(e)}\n{traceback.format_exc()}"
                for cb in self._callbacks.get(task.task_id, []):
                    try:
                        cb(task.task_id, None, error_msg)
                    except Exception as cb_e:
                        logger.error(f"Callback error: {cb_e}")
        
        future.add_done_callback(handle_result)
        logger.info(f"Task {task.task_id} submitted to worker pool")
    
    def _execute_task(self, task_type: TaskType, func: Optional[Callable], data: List) -> Any:
        """Execute task based on type"""
        if func is None:
            return data
            
        if task_type == TaskType.MAP:
            return [func(x) for x in data]
        elif task_type == TaskType.FILTER:
            return [x for x in data if func(x)]
        elif task_type == TaskType.FLATMAP:
            result = []
            for x in data:
                mapped = func(x)
                if mapped:
                    if isinstance(mapped, list):
                        result.extend(mapped)
                    else:
                        result.append(mapped)
            return result
        elif task_type == TaskType.REDUCE:
            if not data:
                return None
            result = data[0]
            for x in data[1:]:
                result = func(result, x)
            return result
        return data
    
    def get_result(self, timeout: float = 60.0) -> Optional[Dict]:
        """Get result from completed futures"""
        with self._lock:
            done_futures = []
            for task_id, future in list(self._futures.items()):
                if future.done():
                    done_futures.append((task_id, future))
            
            for task_id, future in done_futures:
                try:
                    result = future.result()
                    del self._futures[task_id]
                    return {"task_id": task_id, "result": result, "error": None}
                except Exception as e:
                    del self._futures[task_id]
                    return {"task_id": task_id, "result": None, "error": str(e)}
        
        return None
    
    def process_results(self) -> Dict[str, Any]:
        """Process all pending results"""
        results = {}
        
        with self._lock:
            done_futures = []
            for task_id, future in list(self._futures.items()):
                if future.done():
                    done_futures.append((task_id, future))
            
            for task_id, future in done_futures:
                try:
                    result = future.result()
                    results[task_id] = {"task_id": task_id, "result": result, "error": None}
                    del self._futures[task_id]
                    
                    for callback in self._callbacks.get(task_id, []):
                        try:
                            callback(task_id, result, None)
                        except Exception as e:
                            logger.error(f"Callback error: {e}")
                    
                    self._callbacks.pop(task_id, None)
                except Exception as e:
                    results[task_id] = {"task_id": task_id, "result": None, "error": str(e)}
                    del self._futures[task_id]
        
        return results
    
    def shutdown(self) -> None:
        """Shutdown worker pool"""
        logger.info("Shutting down worker pool")
        self.executor.shutdown(wait=True)
        logger.info("Worker pool shutdown complete")


class PartitionManager:
    """
    Manages data partitioning for parallel processing
    """
    
    @staticmethod
    def create_partitions(data: List[Any], num_partitions: int) -> List[List[Any]]:
        """Create partitions from data"""
        if not data:
            return [[] for _ in range(num_partitions)]
        
        partition_size = len(data) // num_partitions
        remainder = len(data) % num_partitions
        
        partitions = []
        start = 0
        
        for i in range(num_partitions):
            end = start + partition_size + (1 if i < remainder else 0)
            partitions.append(data[start:end])
            start = end
        
        return partitions
    
    @staticmethod
    def get_partition_for_key(key: Any, num_partitions: int) -> int:
        """Get partition ID for a given key using hash"""
        return hash(key) % num_partitions
    
    @staticmethod
    def repartition(data: List[Any], num_partitions: int) -> Dict[int, List[Any]]:
        """Repartition data into specified number of partitions"""
        partitions = defaultdict(list)
        
        for item in data:
            if isinstance(item, tuple) and len(item) >= 2:
                key = item[0]
            else:
                key = item
            
            partition_id = PartitionManager.get_partition_for_key(key, num_partitions)
            partitions[partition_id].append(item)
        
        return dict(partitions)
    
    @staticmethod
    def merge_partitions(partitions: Dict[int, List[Any]]) -> List[Any]:
        """Merge partitions into single list"""
        result = []
        for partition_id in sorted(partitions.keys()):
            result.extend(partitions[partition_id])
        return result