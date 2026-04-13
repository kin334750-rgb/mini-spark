"""Performance test script"""

import time
import random
from mini_spark import SparkContext


def benchmark(name, func, iterations=3):
    """Benchmark function"""
    times = []
    for _ in range(iterations):
        start = time.time()
        result = func()
        elapsed = time.time() - start
        times.append(elapsed)
    
    avg_time = sum(times) / len(times)
    return avg_time, result


def main():
    print("=" * 60)
    print("Mini Spark Performance Test")
    print("=" * 60)
    
    data_sizes = [10000, 50000, 100000]
    worker_counts = [1, 2, 4, 8]
    
    print("\n1. Parallel Processing Speedup")
    print("-" * 50)
    print(f"{'Data Size':>12} {'Workers':>8} {'Time (s)':>12} {'Speedup':>10}")
    print("-" * 50)
    
    for size in data_sizes:
        data = list(range(size))
        times = []
        
        for num_workers in worker_counts:
            ctx = SparkContext(app_name="perf", num_workers=num_workers, num_partitions=num_workers)
            rdd = ctx.parallelize(data)
            
            start = time.time()
            result = rdd.map(lambda x: x * 2).filter(lambda x: x % 3 == 0).collect()
            elapsed = time.time() - start
            times.append(elapsed)
            
            ctx.shutdown()
        
        baseline = times[0]
        for i, tw in enumerate(worker_counts):
            speedup = baseline / times[i] if times[i] > 0 else 0
            print(f"{size:>12} {tw:>8} {times[i]:>12.3f} {speedup:>10.2f}x")
    
    print("\n2. Map Operations Performance")
    print("-" * 50)
    
    size = 100000
    data = list(range(size))
    ctx = SparkContext(app_name="perf", num_workers=4, num_partitions=8)
    rdd = ctx.parallelize(data)
    
    avg_time, _ = benchmark("Map", lambda: rdd.map(lambda x: x * 2).count())
    print(f"   Map: {avg_time:.3f}s for {size} elements")
    
    avg_time, _ = benchmark("Filter", lambda: rdd.filter(lambda x: x % 2 == 0).count())
    print(f"   Filter: {avg_time:.3f}s for {size} elements")
    
    avg_time, _ = benchmark("FlatMap", lambda: rdd.flatMap(lambda x: [x, x+1]).count())
    print(f"   FlatMap: {avg_time:.3f}s for {size} elements")
    
    avg_time, _ = benchmark("Reduce", lambda: rdd.reduce(lambda x, y: x + y))
    print(f"   Reduce: {avg_time:.3f}s for {size} elements")
    
    print("\n3. Chained Operations Performance")
    print("-" * 50)
    
    size = 50000
    data = list(range(size))
    rdd = ctx.parallelize(data)
    
    avg_time, _ = benchmark(
        "Chain", 
        lambda: rdd.map(lambda x: x * 2).filter(lambda x: x > 100).map(lambda x: x + 1).collect()
    )
    print(f"   Map->Filter->Map: {avg_time:.3f}s for {size} elements")
    
    print("\n4. CPU Utilization Test (100k elements)")
    print("-" * 50)
    
    import multiprocessing as mp
    print(f"   Available CPU cores: {mp.cpu_count()}")
    
    data = list(range(100000))
    ctx = SparkContext(app_name="perf", num_workers=mp.cpu_count(), num_partitions=mp.cpu_count())
    rdd = ctx.parallelize(data)
    
    avg_time, count = benchmark(
        "CPU Test", 
        lambda: rdd.map(lambda x: x * 2).filter(lambda x: x % 3 == 0).count()
    )
    print(f"   Time: {avg_time:.3f}s")
    print(f"   Throughput: {100000 / avg_time:.0f} elements/s")
    
    ctx.shutdown()
    
    print("\n" + "=" * 60)
    print("Performance Test Complete!")
    print("=" * 60)


if __name__ == "__main__":
    main()