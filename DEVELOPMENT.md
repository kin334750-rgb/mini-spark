# Mini Spark 开发日志

## 开发概述

基于 Python 从零实现简化版 Apache Spark 分布式计算引擎，支持 DAG 任务调度与 map/reduce 编程模型，在单机环境模拟多节点并行计算。

## 开发阶段

### 阶段 1: 项目结构搭建

**时间**: 2026-04-13

**任务**:
- 创建项目目录结构
- 初始化 Python 包结构
- 配置 setup.py 和 pyproject.toml

**目录结构**:
```
mini-spark/
├── mini_spark/
│   ├── core/
│   ├── scheduler/
│   ├── worker/
│   ├── shuffle/
│   └── api/
├── examples/
├── tests/
└── docs/
```

---

### 阶段 2: 核心数据结构实现

**时间**: 2026-04-13

**文件**: `mini_spark/core/models.py`

**实现内容**:
- `Task` 类：任务模型
- `TaskType` 枚举：任务类型（MAP, FILTER, FLATMAP, REDUCE, SHUFFLE, RESULT）
- `RDD` 类：Resilient Distributed Dataset
- `Stage` 类：执行阶段
- `DAG` 类：有向无环图，支持拓扑排序

**关键代码**:
```python
class DAG:
    def topological_sort(self) -> List[List[str]]:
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
```

**问题**: 无

---

### 阶段 3: DAG 调度器实现

**时间**: 2026-04-13

**文件**: `mini_spark/scheduler/scheduler.py`

**实现内容**:
- `DAGScheduler` 类：DAG 调度器，支持任务依赖解析
- `TaskScheduler` 类：任务调度器，协调 DAG 调度器和 Worker 池
- `WorkerPool` 类：占位的 Worker 池
- `create_task` 工厂函数

**功能**:
- 任务提交与依赖管理
- 拓扑排序计算执行顺序
- 任务状态追踪
- 回调机制

---

### 阶段 4: Worker 执行框架

**时间**: 2026-04-13

**文件**: `mini_spark/worker/worker.py`

**实现内容**:
- `WorkerPool` 类：基于 ThreadPoolExecutor 的线程池
- `PartitionManager` 类：数据分区管理
- 任务执行逻辑（map, filter, flatMap, reduce）

**最初尝试**: 使用 multiprocessing 实现

**问题 1**: multiprocessing 序列化问题
```
ERROR: Worker error: 'NoneType' object is not callable
```

**调试过程**:
1. 最初使用 `multiprocessing.Process` 创建 Worker 进程
2. 发现 lambda 函数无法被序列化传递给子进程
3. 尝试多种序列化方案均失败

**解决方案**: 改用 `concurrent.futures.ThreadPoolExecutor`
- 使用线程池代替进程池
- 避免序列化问题
- 简化实现

**修改后的代码**:
```python
class WorkerPool:
    def __init__(self, num_workers: int = None):
        import multiprocessing as mp
        self.num_workers = num_workers or mp.cpu_count()
        self.executor = ThreadPoolExecutor(max_workers=self.num_workers)
```

---

### 阶段 5: Shuffle 机制实现

**时间**: 2026-04-13

**文件**: `mini_spark/shuffle/shuffle.py`

**实现内容**:
- `ShuffleData` 类：Shuffle 数据结构
- `ShuffleManager` 类：Shuffle 管理器
- `ShuffleReader` 类：Shuffle 读取器
- `ShuffleCoordinator` 类：Shuffle 协调器
- `Aggregator` 类：聚合器
- `create_partition_func` 工厂函数

---

### 阶段 6: 容错机制实现

**时间**: 2026-04-13

**文件**: `mini_spark/core/fault_tolerance.py`

**实现内容**:
- `FailureType` 枚举：失败类型
- `TaskRetryInfo` 类：重试信息
- `FailureRecord` 类：失败记录
- `RetryPolicy` 类：重试策略（指数退避）
- `TaskFailureManager` 类：任务失败管理器
- `TaskRescheduler` 类：任务重调度器
- `FaultToleranceManager` 类：容错管理器

---

### 阶段 7: Spark API 实现

**时间**: 2026-04-13

**文件**: `mini_spark/api/context.py`

**实现内容**:
- `SparkContext` 类：主入口
- `SparkRDD` 类：RDD 实现
- `SparkConf` 类：配置类

**问题 2**: 循环导入问题
```
NameError: name 'SparkRDD' is not defined
```

**调试过程**:
- 在 `_run_reduce` 等方法中使用了 `SparkRDD` 类型注解
- 但 `SparkRDD` 在文件末尾才定义
- Python 解释器从上往下执行，导致类型未定义

**解决方案**: 使用 TYPE_CHECKING 和字符串注解
```python
from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from mini_spark.api.context import SparkRDD

def _run_reduce(self, rdd: 'SparkRDD', func: Callable) -> Any:
```

---

### 阶段 8: 整合测试与调试

**时间**: 2026-04-13

**测试文件**: `examples/demo.py`

**问题 3**: filter 操作返回布尔值而非原数据
```
Even numbers from 0-19: [True, False, True, False, ...]
```

**调试过程**:
- 查看 `_run_collect` 方法
- 发现 filter 操作没有正确处理

**解决方案**:
```python
def _run_collect(self, rdd: 'SparkRDD') -> List[Any]:
    for partition in rdd.partitions:
        if hasattr(rdd, '_operation_type') and rdd._operation_type == TaskType.FILTER:
            for item in partition:
                if rdd._func and rdd._func(item):
                    results.append(item)
```

**问题 4**: flatMap 操作未正确展平
```
Words: [['hello', 'world'], ['mini', 'spark', 'is', 'awesome']]
```

**解决方案**: 在 collect 中处理 flatMap
```python
elif hasattr(rdd, '_operation_type') and rdd._operation_type == TaskType.FLATMAP:
    for item in partition:
        mapped = rdd._func(item) if rdd._func else item
        if mapped:
            if isinstance(mapped, list):
                results.extend(mapped)
            else:
                results.append(mapped)
```

**问题 5**: reduce 操作卡住
```
Task task_0 submitted to worker pool
[无限等待]
```

**调试过程**:
- `_run_reduce` 方法使用了 worker_pool 但实现有问题
- worker_pool 是异步的，结果无法及时获取

**解决方案**: 简化 reduce 实现，直接在主线程执行
```python
def _run_reduce(self, rdd: 'SparkRDD', func: Callable) -> Any:
    all_data = []
    for partition in rdd.partitions:
        if rdd._func:
            for item in partition:
                result = rdd._func(item)
                if result is not None:
                    all_data.append(result)
        else:
            all_data.extend(partition)
    
    result = all_data[0]
    for item in all_data[1:]:
        result = func(result, item)
    return result
```

---

### 阶段 9: 性能测试

**时间**: 2026-04-13

**测试文件**: `examples/performance_test.py`

**测试结果**:
```
1. Parallel Processing Speedup
   Data Size  Workers     Time (s)    Speedup
       10000        1        0.000       1.00x
       10000        2        0.000       1.03x
       10000        4        0.000       1.10x
       10000        8        0.000       1.04x
       50000        1        0.002       1.00x
       50000        2        0.002       0.92x
       50000        4        0.002       0.95x
       50000        8        0.002       0.89x
      100000        1        0.007       1.00x
      100000        2        0.010       0.70x
      100000        4        0.008       0.89x
      100000        8        0.009       0.84x
```

**分析**:
- 由于是单进程内的线程池，GIL 导致多线程并行效果不明显
- 数据量较小时，开销超过计算收益
- 对于 CPU 密集型任务，多线程无法真正并行

**改进方向**:
- 使用 multiprocessing 实现真正的并行
- 需要解决 lambda 函数序列化问题
- 或者使用 joblib、ray 等分布式计算库

---

### 阶段 10: GitHub 上传

**时间**: 2026-04-13

**操作**:
1. 初始化 git 仓库
2. 创建 .gitignore
3. 提交代码
4. 创建 GitHub 仓库
5. 推送代码

---

## 经验总结

1. **multiprocessing vs threading**: Python 的 GIL 限制了多线程的并行能力，对于 CPU 密集型任务，多线程无法提升性能
2. **序列化问题**: 使用 multiprocessing 时，lambda 函数无法被 pickle 序列化，这是 Python 的限制
3. **类型注解**: 在同一文件中使用前向引用时，需要使用 TYPE_CHECKING 或字符串注解
4. **调试技巧**: 使用小数据集快速验证功能，避免等待时间过长

## 后续改进

1. 使用 `multiprocessing.Pool` 配合 `cloudpickle` 实现真正的并行
2. 添加更多 RDD 操作（如 cogroup, fold, aggregate 等）
3. 实现分布式文件系统支持
4. 添加性能监控和可视化