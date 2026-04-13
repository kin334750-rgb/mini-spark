"""Tests for Mini Spark core functionality"""

import unittest
import time
from mini_spark.core.models import DAG, Task, TaskType, RDD
from mini_spark.scheduler.scheduler import DAGScheduler
from mini_spark.worker.worker import WorkerPool, PartitionManager


class TestDAGScheduler(unittest.TestCase):
    """Test DAG scheduling functionality"""
    
    def setUp(self):
        self.scheduler = DAGScheduler()
    
    def test_add_task(self):
        """Test adding tasks to DAG"""
        task = Task(task_id="task1", task_type=TaskType.MAP)
        task_id = self.scheduler.submit_task(task)
        
        self.assertEqual(self.scheduler.get_task_status(task_id), "pending")
    
    def test_task_dependency(self):
        """Test task dependency"""
        task1 = Task(task_id="task1", task_type=TaskType.MAP)
        task2 = Task(task_id="task2", task_type=TaskType.FILTER)
        
        self.scheduler.submit_task(task1)
        self.scheduler.submit_task(task2)
        self.scheduler.add_dependency("task1", "task2")
        
        self.assertIn("task1", task2.deps)
    
    def test_topological_sort(self):
        """Test topological sort"""
        task1 = Task(task_id="task1", task_type=TaskType.MAP)
        task2 = Task(task_id="task2", task_type=TaskType.FILTER)
        task3 = Task(task_id="task3", task_type=TaskType.REDUCE)
        
        self.scheduler.submit_task(task1)
        self.scheduler.submit_task(task2)
        self.scheduler.submit_task(task3)
        
        self.scheduler.add_dependency("task1", "task2")
        self.scheduler.add_dependency("task2", "task3")
        
        stages = self.scheduler.compute_execution_order()
        
        self.assertEqual(len(stages), 3)
        self.assertIn("task1", stages[0])
        self.assertIn("task2", stages[1])
        self.assertIn("task3", stages[2])


class TestPartitionManager(unittest.TestCase):
    """Test data partitioning"""
    
    def test_create_partitions(self):
        """Test partition creation"""
        data = list(range(100))
        partitions = PartitionManager.create_partitions(data, 4)
        
        self.assertEqual(len(partitions), 4)
        self.assertEqual(sum(len(p) for p in partitions), 100)
    
    def test_partition_distribution(self):
        """Test partition distribution"""
        data = list(range(10))
        partitions = PartitionManager.create_partitions(data, 3)
        
        self.assertEqual(len(partitions[0]), 4)
        self.assertEqual(len(partitions[1]), 3)
        self.assertEqual(len(partitions[2]), 3)
    
    def test_repartition(self):
        """Test repartitioning"""
        data = [(i % 3, i) for i in range(10)]
        partitions = PartitionManager.repartition(data, 3)
        
        self.assertEqual(len(partitions), 3)
        for pid in range(3):
            self.assertTrue(all(hash(k) % 3 == pid for k, v in partitions[pid]))


class TestWorkerPool(unittest.TestCase):
    """Test worker pool functionality"""
    
    def setUp(self):
        self.pool = WorkerPool(num_workers=2)
    
    def tearDown(self):
        self.pool.shutdown()
    
    def test_submit_task(self):
        """Test task submission"""
        task = Task(
            task_id="test_task",
            task_type=TaskType.MAP,
            func=lambda x: x * 2,
            partitions=[[1, 2, 3], [4, 5, 6]]
        )
        
        submitted = False
        def callback(task_id, result, error):
            nonlocal submitted
            submitted = True
        
        self.pool.submit_task(task, callback)
        
        time.sleep(2)
        
        results = self.pool.process_results()
        self.assertTrue(len(results) > 0 or submitted)


class TestIntegration(unittest.TestCase):
    """Integration tests"""
    
    def test_simple_map(self):
        """Test simple map operation"""
        pool = WorkerPool(num_workers=2)
        
        task = Task(
            task_id="map_task",
            task_type=TaskType.MAP,
            func=lambda x: x * 2,
            partitions=[[1, 2, 3]]
        )
        
        pool.submit_task(task)
        time.sleep(1)
        
        results = pool.process_results()
        
        pool.shutdown()
        
        self.assertTrue(len(results) > 0 or task.task_id in results)


if __name__ == "__main__":
    unittest.main()