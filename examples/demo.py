"""Demo script for Mini Spark"""

import time
import random
from mini_spark import SparkContext


def main():
    print("=" * 60)
    print("Mini Spark Demo")
    print("=" * 60)
    
    ctx = SparkContext(app_name="demo", num_workers=4, num_partitions=8)
    
    print("\n1. Basic Map Operations")
    print("-" * 40)
    data = list(range(1, 11))
    rdd = ctx.parallelize(data)
    result = rdd.map(lambda x: x * 2).collect()
    print(f"   Input: {data}")
    print(f"   Map x*2: {result}")
    
    print("\n2. Filter Operations")
    print("-" * 40)
    data = list(range(20))
    rdd = ctx.parallelize(data)
    result = rdd.filter(lambda x: x % 2 == 0).collect()
    print(f"   Even numbers from 0-19: {result}")
    
    print("\n3. FlatMap Operations")
    print("-" * 40)
    data = ["hello world", "mini spark is awesome"]
    rdd = ctx.parallelize(data)
    result = rdd.flatMap(lambda x: x.split()).collect()
    print(f"   Input: {data}")
    print(f"   Words: {result}")
    
    print("\n4. Reduce Operations")
    print("-" * 40)
    data = list(range(1, 11))
    rdd = ctx.parallelize(data)
    result = rdd.reduce(lambda x, y: x + y)
    print(f"   Sum 1-10: {result}")
    
    print("\n5. Word Count Example")
    print("-" * 40)
    text_data = [
        "hello world",
        "hello spark",
        "world of spark",
        "mini spark demo"
    ]
    rdd = ctx.parallelize(text_data)
    words_rdd = rdd.flatMap(lambda x: x.split())
    words = words_rdd.collect()
    from collections import Counter
    word_counts = Counter(words)
    print(f"   Text: {text_data}")
    print(f"   Word counts: {dict(word_counts)}")
    
    print("\n6. Chained Operations")
    print("-" * 40)
    data = list(range(100))
    rdd = ctx.parallelize(data)
    result = (rdd
              .filter(lambda x: x % 3 == 0)
              .map(lambda x: x * 2)
              .filter(lambda x: x > 50)
              .take(10))
    print(f"   Filter x%3==0 -> x*2 -> x>50, take 10: {result}")
    
    print("\n7. Distinct & Union")
    print("-" * 40)
    rdd1 = ctx.parallelize([1, 2, 3, 4, 5])
    rdd2 = ctx.parallelize([4, 5, 6, 7, 8])
    
    union_result = rdd1.union(rdd2).collect()
    print(f"   Union: {sorted(union_result)}")
    
    intersect_result = rdd1.intersection(rdd2).collect()
    print(f"   Intersection: {sorted(intersect_result)}")
    
    print("\n8. Performance Test (100k elements)")
    print("-" * 40)
    data = list(range(100000))
    rdd = ctx.parallelize(data)
    
    start = time.time()
    result = rdd.map(lambda x: x * 2).filter(lambda x: x % 3 == 0).count()
    elapsed = time.time() - start
    
    print(f"   Processed 100k elements in {elapsed:.3f}s")
    print(f"   Count (divisible by 3): {result}")
    
    ctx.shutdown()
    print("\n" + "=" * 60)
    print("Demo Complete!")
    print("=" * 60)


if __name__ == "__main__":
    main()