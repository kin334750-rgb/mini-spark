"""Core data structures for Mini Spark DAG"""

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Set
from enum import Enum
import uuid


class TaskType(Enum):
    """Task types in the DAG"""
    MAP = "map"
    FILTER = "filter"
    FLATMAP = "flatmap"
    REDUCE = "reduce"
    SHUFFLE = "shuffle"
    RESULT = "result"


@dataclass
class Task:
    """Represents a single task in the DAG"""
    task_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    task_type: TaskType = TaskType.MAP
    func: Optional[Callable] = None
    deps: List[str] = field(default_factory=list)
    partitions: List[Any] = field(default_factory=list)
    output_partitions: Dict[int, Any] = field(default_factory=dict)
    status: str = "pending"
    result: Any = None
    error: Optional[str] = None
    attempt: int = 0
    shuffle_id: Optional[str] = None

    def __hash__(self):
        return hash(self.task_id)


class RDD:
    """Resilient Distributed Dataset"""
    
    def __init__(self, partitions: List[Any], ctx: 'SparkContext'):
        self.partitions = partitions
        self.ctx = ctx
        self._id = str(uuid.uuid4())
        self._dependencies = []
        self._func = None
    
    def map(self, func: Callable) -> 'RDD':
        """Apply map function to each element"""
        rdd = RDD(self.partitions, self.ctx)
        rdd._func = func
        rdd._dependencies = [(self, lambda x: x)]
        return rdd
    
    def filter(self, func: Callable) -> 'RDD':
        """Filter elements based on predicate"""
        rdd = RDD(self.partitions, self.ctx)
        rdd._func = lambda x: x if func(x) else None
        rdd._dependencies = [(self, lambda x: x)]
        return rdd
    
    def flatMap(self, func: Callable) -> 'RDD':
        """Apply function and flatten results"""
        rdd = RDD(self.partitions, self.ctx)
        rdd._func = lambda x: func(x)
        rdd._dependencies = [(self, lambda x: x)]
        return rdd
    
    def reduce(self, func: Callable) -> Any:
        """Reduce all elements using function"""
        return self.ctx._run_reduce(self, func)
    
    def collect(self) -> List[Any]:
        """Collect all elements"""
        return self.ctx._run_collect(self)
    
    def count(self) -> int:
        """Count elements"""
        return self.ctx._run_count(self)
    
    def first(self) -> Any:
        """Get first element"""
        return self.ctx._run_first(self)


@dataclass
class Stage:
    """Represents a stage in the DAG execution"""
    stage_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    tasks: List[Task] = field(default_factory=list)
    depends_on: List[str] = field(default_factory=list)
    status: str = "pending"
    shuffle_id: Optional[str] = None


class DAG:
    """Directed Acyclic Graph for task scheduling"""
    
    def __init__(self):
        self.tasks: Dict[str, Task] = {}
        self.stages: Dict[str, Stage] = {}
        self.adjacency: Dict[str, Set[str]] = {}
        self.reverse_adj: Dict[str, Set[str]] = {}
    
    def add_task(self, task: Task) -> None:
        """Add a task to the DAG"""
        self.tasks[task.task_id] = task
        if task.task_id not in self.adjacency:
            self.adjacency[task.task_id] = set()
        if task.task_id not in self.reverse_adj:
            self.reverse_adj[task.task_id] = set()
    
    def add_edge(self, from_task: str, to_task: str) -> None:
        """Add dependency edge between tasks"""
        if from_task in self.adjacency:
            self.adjacency[from_task].add(to_task)
        if to_task in self.reverse_adj:
            self.reverse_adj[to_task].add(from_task)
    
    def topological_sort(self) -> List[List[str]]:
        """
        Perform topological sort using Kahn's algorithm
        Returns stages in execution order (tasks that can run in parallel are in same list)
        """
        in_degree = {task_id: len(self.reverse_adj.get(task_id, set())) 
                     for task_id in self.tasks}
        
        stages = []
        remaining = set(self.tasks.keys())
        
        while remaining:
            current_level = [t for t in remaining if in_degree[t] == 0]
            
            if not current_level:
                raise ValueError("Circular dependency detected in DAG")
            
            stages.append(current_level)
            
            for task_id in current_level:
                remaining.remove(task_id)
                for neighbor in self.adjacency.get(task_id, set()):
                    in_degree[neighbor] -= 1
        
        return stages
    
    def get_ready_tasks(self) -> List[Task]:
        """Get tasks with no pending dependencies"""
        ready = []
        for task_id, task in self.tasks.items():
            if task.status == "pending":
                deps_satisfied = all(
                    self.tasks[dep_id].status in ("completed", "failed")
                    for dep_id in task.deps
                    if dep_id in self.tasks
                )
                if deps_satisfied:
                    ready.append(task)
        return ready