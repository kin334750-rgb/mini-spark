"""Tests for Spark API"""

import unittest
import time
import random
from mini_spark.api.context import SparkContext, SparkConf


class TestSparkContext(unittest.TestCase):
    """Test SparkContext functionality"""
    
    def setUp(self):
        self.ctx = SparkContext(app_name="test", num_workers=2, num_partitions=4)
    
    def tearDown(self):
        self.ctx.shutdown()
    
    def test_parallelize(self):
        """Test parallelize"""
        data = list(range(100))
        rdd = self.ctx.parallelize(data, num_partitions=4)
        
        self.assertEqual(rdd.count(), 100)
    
    def test_map(self):
        """Test map operation"""
        data = list(range(10))
        rdd = self.ctx.parallelize(data)
        result_rdd = rdd.map(lambda x: x * 2)
        
        result = result_rdd.collect()
        
        expected = list(range(10))
        expected = [x * 2 for x in expected]
        
        self.assertEqual(sorted(result), expected)
    
    def test_filter(self):
        """Test filter operation"""
        data = list(range(20))
        rdd = self.ctx.parallelize(data)
        result_rdd = rdd.filter(lambda x: x % 2 == 0)
        
        result = result_rdd.collect()
        
        self.assertEqual(len(result), 10)
        self.assertTrue(all(x % 2 == 0 for x in result))
    
    def test_flatMap(self):
        """Test flatMap operation"""
        data = ["hello world", "foo bar"]
        rdd = self.ctx.parallelize(data)
        result_rdd = rdd.flatMap(lambda x: x.split())
        
        result = result_rdd.collect()
        
        self.assertEqual(sorted(result), ["bar", "hello", "world", "foo"])
    
    def test_reduce(self):
        """Test reduce operation"""
        data = list(range(1, 11))
        rdd = self.ctx.parallelize(data)
        result = rdd.reduce(lambda x, y: x + y)
        
        self.assertEqual(result, 55)
    
    def test_distinct(self):
        """Test distinct operation"""
        data = [1, 2, 2, 3, 3, 3, 4, 4, 4, 4]
        rdd = self.ctx.parallelize(data)
        result_rdd = rdd.distinct()
        
        result = result_rdd.collect()
        
        self.assertEqual(sorted(result), [1, 2, 3, 4])
    
    def test_union(self):
        """Test union operation"""
        data1 = [1, 2, 3]
        data2 = [3, 4, 5]
        
        rdd1 = self.ctx.parallelize(data1)
        rdd2 = self.ctx.parallelize(data2)
        
        result_rdd = rdd1.union(rdd2)
        result = result_rdd.collect()
        
        self.assertEqual(sorted(result), [1, 2, 3, 3, 4, 5])
    
    def test_intersection(self):
        """Test intersection operation"""
        data1 = [1, 2, 3, 4]
        data2 = [3, 4, 5, 6]
        
        rdd1 = self.ctx.parallelize(data1)
        rdd2 = self.ctx.parallelize(data2)
        
        result_rdd = rdd1.intersection(rdd2)
        result = result_rdd.collect()
        
        self.assertEqual(sorted(result), [3, 4])
    
    def test_take(self):
        """Test take operation"""
        data = list(range(100))
        rdd = self.ctx.parallelize(data)
        
        result = rdd.take(5)
        
        self.assertEqual(len(result), 5)
    
    def test_first(self):
        """Test first operation"""
        data = list(range(100))
        rdd = self.ctx.parallelize(data)
        
        result = rdd.first()
        
        self.assertEqual(result, 0)
    
    def test_reduce_by_key(self):
        """Test reduceByKey operation"""
        data = [("a", 1), ("b", 2), ("a", 3), ("b", 4)]
        rdd = self.ctx.parallelize(data)
        
        result = rdd.reduceByKey(lambda x, y: x + y)
        result_dict = dict(result)
        
        self.assertEqual(result_dict.get("a"), 4)
        self.assertEqual(result_dict.get("b"), 6)
    
    def test_group_by_key(self):
        """Test groupByKey operation"""
        data = [("a", 1), ("b", 2), ("a", 3), ("b", 4)]
        rdd = self.ctx.parallelize(data)
        
        result = rdd.groupByKey()
        result_dict = dict(result)
        
        self.assertEqual(sorted(result_dict.get("a")), [1, 3])
        self.assertEqual(sorted(result_dict.get("b")), [2, 4])
    
    def test_chain_operations(self):
        """Test chained operations"""
        data = list(range(20))
        rdd = self.ctx.parallelize(data)
        
        result = (rdd
                  .filter(lambda x: x % 2 == 0)
                  .map(lambda x: x * 2)
                  .reduce(lambda x, y: x + y))
        
        self.assertEqual(result, 180)


class TestSparkConf(unittest.TestCase):
    """Test SparkConf"""
    
    def test_set_get(self):
        """Test configuration"""
        conf = SparkConf()
        conf.set("spark.test.key", "test_value")
        
        self.assertEqual(conf.get("spark.test.key"), "test_value")
    
    def test_default_values(self):
        """Test default values"""
        conf = SparkConf()
        
        self.assertEqual(conf.get("spark.app.name"), "mini-spark")


class TestPerformance(unittest.TestCase):
    """Performance tests"""
    
    def test_large_data_map(self):
        """Test map on large data"""
        ctx = SparkContext(app_name="perf", num_workers=4, num_partitions=8)
        
        data = list(range(100000))
        rdd = ctx.parallelize(data)
        
        start = time.time()
        result = rdd.map(lambda x: x * 2).collect()
        elapsed = time.time() - start
        
        ctx.shutdown()
        
        self.assertEqual(len(result), 100000)
        print(f"Map 100k elements: {elapsed:.3f}s")
    
    def test_parallel_performance(self):
        """Test parallel performance"""
        ctx = SparkContext(app_name="perf", num_workers=4, num_partitions=8)
        
        data = list(range(10000))
        rdd = ctx.parallelize(data)
        
        start = time.time()
        result = rdd.map(lambda x: x * 2).filter(lambda x: x > 1000).collect()
        elapsed = time.time() - start
        
        ctx.shutdown()
        
        print(f"Chain operations: {elapsed:.3f}s")


if __name__ == "__main__":
    unittest.main()