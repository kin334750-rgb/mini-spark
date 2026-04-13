"""Spark API - map/filter/reduce and RDD operations"""

import logging
import multiprocessing as mp
from typing import Any, Callable, Dict, List, Optional, Tuple, TYPE_CHECKING
from collections import defaultdict
import time
import uuid

if TYPE_CHECKING:
    from mini_spark.api.context import SparkRDD

from mini_spark.core.models import DAG, Task, TaskType, RDD
from mini_spark.scheduler.scheduler import DAGScheduler
from mini_spark.worker.worker import WorkerPool, PartitionManager
from mini_spark.shuffle.shuffle import ShuffleCoordinator
from mini_spark.core.fault_tolerance import FaultToleranceManager

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class SparkContext:
    """
    Main entry point for Mini Spark
    Provides Spark-like API for distributed computing
    """
    
    def __init__(self, app_name: str = "mini-spark", 
                 num_workers: int = None,
                 num_partitions: int = None):
        self.app_name = app_name
        self.num_workers = num_workers or mp.cpu_count()
        self.num_partitions = num_partitions or self.num_workers
        
        self.dag_scheduler = DAGScheduler()
        self.worker_pool = WorkerPool(num_workers=self.num_workers)
        self.shuffle_coordinator = ShuffleCoordinator(num_partitions=self.num_partitions)
        self.fault_tolerance = FaultToleranceManager(max_retries=3)
        
        self._tasks: Dict[str, Task] = {}
        self._rdd_counter = 0
        self._task_counter = 0
        
        logger.info(f"SparkContext created: {app_name}, {self.num_workers} workers, {self.num_partitions} partitions")
    
    def parallelize(self, data: List[Any], num_partitions: int = None) -> RDD:
        """Create RDD from local data"""
        num_partitions = num_partitions or self.num_partitions
        
        partitions = PartitionManager.create_partitions(data, num_partitions)
        
        rdd = SparkRDD(partitions, self, rdd_id=f"rdd_{self._rdd_counter}")
        self._rdd_counter += 1
        
        logger.info(f"Created RDD with {num_partitions} partitions, {len(data)} elements")
        return rdd
    
    def textFile(self, path: str, num_partitions: int = None) -> RDD:
        """Load text file as RDD"""
        try:
            with open(path, 'r') as f:
                data = [line.strip() for line in f if line.strip()]
            return self.parallelize(data, num_partitions)
        except Exception as e:
            logger.error(f"Failed to load file: {e}")
            raise
    
    def _create_task(self, task_type: TaskType, func: Callable, 
                     partitions: List[Any], deps: List[str] = None) -> Task:
        """Create a task"""
        task = Task(
            task_id=f"task_{self._task_counter}",
            task_type=task_type,
            func=func,
            partitions=partitions,
            deps=deps or []
        )
        self._task_counter += 1
        self._tasks[task.task_id] = task
        return task
    
    def _run_reduce(self, rdd: 'SparkRDD', func: Callable) -> Any:
        """Execute reduce operation"""
        logger.info("Starting reduce operation")
        
        all_data = []
        for partition in rdd.partitions:
            if rdd._func:
                for item in partition:
                    result = rdd._func(item)
                    if result is not None:
                        all_data.append(result)
            else:
                all_data.extend(partition)
        
        if not all_data:
            return None
        
        result = all_data[0]
        for item in all_data[1:]:
            result = func(result, item)
        
        logger.info(f"Reduce completed: {result}")
        return result
    
    def _run_collect(self, rdd: 'SparkRDD') -> List[Any]:
        """Execute collect operation"""
        logger.info("Starting collect operation")
        
        results = []
        
        for partition in rdd.partitions:
            if hasattr(rdd, '_operation_type') and rdd._operation_type == TaskType.FILTER:
                for item in partition:
                    if rdd._func and rdd._func(item):
                        results.append(item)
            elif hasattr(rdd, '_operation_type') and rdd._operation_type == TaskType.FLATMAP:
                for item in partition:
                    mapped = rdd._func(item) if rdd._func else item
                    if mapped:
                        if isinstance(mapped, list):
                            results.extend(mapped)
                        else:
                            results.append(mapped)
            elif rdd._func:
                for item in partition:
                    result = rdd._func(item)
                    if result is not None:
                        results.append(result)
            else:
                results.extend(partition)
        
        logger.info(f"Collect completed: {len(results)} elements")
        return results
    
    def _run_count(self, rdd: 'SparkRDD') -> int:
        """Execute count operation"""
        count = sum(len(p) for p in rdd.partitions)
        return count
    
    def _run_first(self, rdd: 'SparkRDD') -> Any:
        """Execute first operation"""
        for partition in rdd.partitions:
            if partition:
                if rdd._func:
                    result = rdd._func(partition[0])
                    if result is not None:
                        return result
                return partition[0]
        return None
    
    def _run_map_partitions(self, rdd: 'SparkRDD', func: Callable) -> List[Any]:
        """Execute mapPartitions operation"""
        results = []
        for partition in rdd.partitions:
            if func:
                result = func(partition)
                results.extend(result if isinstance(result, list) else [result])
        return results
    
    def shutdown(self) -> None:
        """Shutdown SparkContext"""
        logger.info("Shutting down SparkContext")
        self.worker_pool.shutdown()
        self.fault_tolerance.stop_monitoring()
    
    def get_conf(self) -> Dict[str, Any]:
        """Get configuration"""
        return {
            "app_name": self.app_name,
            "num_workers": self.num_workers,
            "num_partitions": self.num_partitions
        }


class SparkRDD(RDD):
    """
    Resilient Distributed Dataset with Spark-like API
    """
    
    def __init__(self, partitions: List[Any], ctx: SparkContext, rdd_id: str = None):
        super().__init__(partitions, ctx)
        self.rdd_id = rdd_id or str(uuid.uuid4())
    
    def map(self, func: Callable) -> 'SparkRDD':
        """Apply map function to each element"""
        return self._map_operation(TaskType.MAP, func)
    
    def filter(self, func: Callable) -> 'SparkRDD':
        """Filter elements based on predicate"""
        return self._map_operation(TaskType.FILTER, func)
    
    def flatMap(self, func: Callable) -> 'SparkRDD':
        """Apply function and flatten results"""
        return self._map_operation(TaskType.FLATMAP, func)
    
    def _map_operation(self, task_type: TaskType, func: Callable) -> 'SparkRDD':
        """Execute map operation"""
        new_rdd = SparkRDD(self.partitions, self.ctx, rdd_id=f"rdd_{self.ctx._rdd_counter}")
        self.ctx._rdd_counter += 1
        
        new_rdd._func = func
        new_rdd._operation_type = task_type
        new_rdd._dependencies = [(self, lambda x: x)]
        
        logger.debug(f"Created {task_type.value} RDD")
        return new_rdd
    
    def reduce(self, func: Callable) -> Any:
        """Reduce all elements using function"""
        return self.ctx._run_reduce(self, func)
    
    def collect(self) -> List[Any]:
        """Collect all elements to driver"""
        return self.ctx._run_collect(self)
    
    def count(self) -> int:
        """Count elements"""
        return self.ctx._run_count(self)
    
    def first(self) -> Any:
        """Get first element"""
        return self.ctx._run_first(self)
    
    def mapPartitions(self, func: Callable) -> 'SparkRDD':
        """Apply function to each partition"""
        results = self.ctx._run_map_partitions(self, func)
        
        new_rdd = SparkRDD([results], self.ctx, rdd_id=f"rdd_{self.ctx._rdd_counter}")
        self.ctx._rdd_counter += 1
        return new_rdd
    
    def distinct(self) -> 'SparkRDD':
        """Return distinct elements"""
        all_data = self.collect()
        unique_data = list(set(all_data))
        
        new_rdd = SparkRDD([unique_data], self.ctx, rdd_id=f"rdd_{self.ctx._rdd_counter}")
        self.ctx._rdd_counter += 1
        return new_rdd
    
    def union(self, other: 'SparkRDD') -> 'SparkRDD':
        """Union with another RDD"""
        all_data = self.collect() + other.collect()
        
        new_rdd = SparkRDD([all_data], self.ctx, rdd_id=f"rdd_{self.ctx._rdd_counter}")
        self.ctx._rdd_counter += 1
        return new_rdd
    
    def intersection(self, other: 'SparkRDD') -> 'SparkRDD':
        """Intersection with another RDD"""
        self_data = set(self.collect())
        other_data = set(other.collect())
        result = list(self_data & other_data)
        
        new_rdd = SparkRDD([result], self.ctx, rdd_id=f"rdd_{self.ctx._rdd_counter}")
        self.ctx._rdd_counter += 1
        return new_rdd
    
    def subtract(self, other: 'SparkRDD') -> 'SparkRDD':
        """Subtract another RDD"""
        self_data = set(self.collect())
        other_data = set(other.collect())
        result = list(self_data - other_data)
        
        new_rdd = SparkRDD([result], self.ctx, rdd_id=f"rdd_{self.ctx._rdd_counter}")
        self.ctx._rdd_counter += 1
        return new_rdd
    
    def take(self, n: int) -> List[Any]:
        """Take first n elements"""
        results = []
        for partition in self.partitions:
            for item in partition:
                if self._func:
                    result = self._func(item)
                    if result is not None:
                        results.append(result)
                else:
                    results.append(item)
                
                if len(results) >= n:
                    return results
        return results
    
    def foreach(self, func: Callable) -> None:
        """Apply function to each element"""
        for partition in self.partitions:
            for item in partition:
                if self._func:
                    func(self._func(item))
                else:
                    func(item)
    
    def reduceByKey(self, func: Callable, num_partitions: int = None) -> List[Tuple[Any, Any]]:
        """Reduce by key"""
        num_partitions = num_partitions or self.ctx.num_partitions
        
        data = self.collect()
        
        pairs = []
        for item in data:
            if isinstance(item, tuple) and len(item) >= 2:
                pairs.append(item)
            else:
                pairs.append((item, 1))
        
        partitions = PartitionManager.repartition(pairs, num_partitions)
        
        result = {}
        for partition_id, items in partitions.items():
            key_values = defaultdict(list)
            for key, value in items:
                key_values[key].append(value)
            
            for key, values in key_values.items():
                if key not in result:
                    result[key] = values[0]
                else:
                    for v in values[1:]:
                        result[key] = func(result[key], v)
        
        return list(result.items())
    
    def groupByKey(self, num_partitions: int = None) -> List[Tuple[Any, List[Any]]]:
        """Group by key"""
        num_partitions = num_partitions or self.ctx.num_partitions
        
        data = self.collect()
        
        pairs = []
        for item in data:
            if isinstance(item, tuple) and len(item) >= 2:
                pairs.append(item)
            else:
                pairs.append((item, 1))
        
        partitions = PartitionManager.repartition(pairs, num_partitions)
        
        result = {}
        for partition_id, items in partitions.items():
            for key, value in items:
                if key not in result:
                    result[key] = []
                result[key].append(value)
        
        return list(result.items())
    
    def sortByKey(self, ascending: bool = True, num_partitions: int = None) -> 'SparkRDD':
        """Sort by key"""
        pairs = self.reduceByKey(lambda x, y: y, num_partitions)
        
        sorted_pairs = sorted(pairs, key=lambda x: x[0], reverse=not ascending)
        
        new_rdd = SparkRDD([sorted_pairs], self.ctx, rdd_id=f"rdd_{self.ctx._rdd_counter}")
        self.ctx._rdd_counter += 1
        return new_rdd
    
    def join(self, other: 'SparkRDD', num_partitions: int = None) -> 'SparkRDD':
        """Join two RDDs"""
        num_partitions = num_partitions or self.ctx.num_partitions
        
        self_data = self.reduceByKey(lambda x, y: (x, y), num_partitions)
        other_data = other.reduceByKey(lambda x, y: (x, y), num_partitions)
        
        self_dict = dict(self_data)
        other_dict = dict(other_data)
        
        result = []
        for key in self_dict:
            if key in other_dict:
                result.append((key, (self_dict[key], other_dict[key])))
        
        new_rdd = SparkRDD([result], self.ctx, rdd_id=f"rdd_{self.ctx._rdd_counter}")
        self.ctx._rdd_counter += 1
        return new_rdd


class SparkConf:
    """Configuration for Spark"""
    
    def __init__(self):
        self._config = {
            "spark.app.name": "mini-spark",
            "spark.master": "local[*]",
            "spark.default.parallelism": mp.cpu_count(),
            "spark.task.maxFailures": 3,
        }
    
    def set(self, key: str, value: Any) -> 'SparkConf':
        """Set configuration"""
        self._config[key] = value
        return self
    
    def get(self, key: str, default: Any = None) -> Any:
        """Get configuration"""
        return self._config.get(key, default)
    
    def getAll(self) -> Dict[str, Any]:
        """Get all configurations"""
        return self._config.copy()