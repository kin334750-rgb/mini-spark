"""Shuffle mechanism for data redistribution between stages"""

import logging
import hashlib
import tempfile
import os
import pickle
import uuid
from typing import Any, Callable, Dict, List, Optional, Tuple
from collections import defaultdict
from pathlib import Path

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class ShuffleData:
    """Represents shuffle data between map and reduce stages"""
    
    def __init__(self, shuffle_id: str, num_partitions: int):
        self.shuffle_id = shuffle_id
        self.num_partitions = num_partitions
        self.map_outputs: Dict[int, Dict[int, List[Any]]] = defaultdict(lambda: defaultdict(list))
        self.combined_outputs: Dict[int, List[Any]] = {}
    
    def add_map_output(self, map_id: int, partition_id: int, data: List[Any]) -> None:
        """Add output from a map task"""
        self.map_outputs[map_id][partition_id].extend(data)
    
    def get_partition_data(self, partition_id: int) -> List[Any]:
        """Get all data for a specific partition"""
        if partition_id not in self.combined_outputs:
            self.combined_outputs[partition_id] = []
            for map_id in sorted(self.map_outputs.keys()):
                self.combined_outputs[partition_id].extend(
                    self.map_outputs[map_id].get(partition_id, [])
                )
        return self.combined_outputs[partition_id]
    
    def get_all_partition_data(self) -> Dict[int, List[Any]]:
        """Get data for all partitions"""
        return {pid: self.get_partition_data(pid) 
                for pid in range(self.num_partitions)}


class ShuffleManager:
    """
    Manages shuffle operations for data redistribution
    Handles map output writing and reduce input reading
    """
    
    def __init__(self, temp_dir: str = None):
        self.temp_dir = temp_dir or tempfile.mkdtemp(prefix="mini_spark_shuffle_")
        self.shuffle_data: Dict[str, ShuffleData] = {}
        self._ensure_temp_dir()
    
    def _ensure_temp_dir(self) -> None:
        """Ensure temp directory exists"""
        Path(self.temp_dir).mkdir(parents=True, exist_ok=True)
    
    def create_shuffle(self, shuffle_id: str, num_partitions: int) -> ShuffleData:
        """Create a new shuffle operation"""
        shuffle_data = ShuffleData(shuffle_id, num_partitions)
        self.shuffle_data[shuffle_id] = shuffle_data
        logger.info(f"Created shuffle {shuffle_id} with {num_partitions} partitions")
        return shuffle_data
    
    def write_map_output(self, shuffle_id: str, map_id: int, 
                         partition_func: Callable, 
                         data: List[Any]) -> None:
        """Write map task output to shuffle files"""
        if shuffle_id not in self.shuffle_data:
            raise ValueError(f"Shuffle {shuffle_id} not found")
        
        partitions = defaultdict(list)
        for item in data:
            partition_id = partition_func(item)
            partitions[partition_id].append(item)
        
        shuffle_data = self.shuffle_data[shuffle_id]
        for partition_id, partition_data in partitions.items():
            shuffle_data.add_map_output(map_id, partition_id, partition_data)
        
        logger.debug(f"Map task {map_id} wrote {len(data)} items to shuffle {shuffle_id}")
    
    def get_shuffle_reader(self, shuffle_id: str) -> 'ShuffleReader':
        """Get shuffle reader for reduce tasks"""
        if shuffle_id not in self.shuffle_data:
            raise ValueError(f"Shuffle {shuffle_id} not found")
        
        return ShuffleReader(self.shuffle_data[shuffle_id])
    
    def cleanup(self, shuffle_id: Optional[str] = None) -> None:
        """Clean up shuffle data"""
        if shuffle_id:
            self.shuffle_data.pop(shuffle_id, None)
        else:
            self.shuffle_data.clear()
        
        logger.info(f"Cleaned up shuffle data")


class ShuffleReader:
    """Reads shuffle data for reduce tasks"""
    
    def __init__(self, shuffle_data: ShuffleData):
        self.shuffle_data = shuffle_data
    
    def get_partition(self, partition_id: int) -> List[Any]:
        """Get data for specific partition"""
        return self.shuffle_data.get_partition_data(partition_id)
    
    def get_all_partitions(self) -> Dict[int, List[Any]]:
        """Get all partition data"""
        return self.shuffle_data.get_all_partition_data()


class ShuffleCoordinator:
    """
    Coordinates shuffle operations between map and reduce stages
    Manages shuffle write/read and provides aggregation
    """
    
    def __init__(self, num_partitions: int = 4):
        self.num_partitions = num_partitions
        self.shuffle_manager = ShuffleManager()
        self.active_shuffles: Dict[str, ShuffleData] = {}
    
    def start_shuffle(self, stage_id: str, num_partitions: int = None) -> str:
        """Start a new shuffle operation"""
        shuffle_id = f"{stage_id}_{uuid.uuid4().hex[:8]}"
        num_partitions = num_partitions or self.num_partitions
        
        shuffle_data = self.shuffle_manager.create_shuffle(shuffle_id, num_partitions)
        self.active_shuffles[shuffle_id] = shuffle_data
        
        logger.info(f"Started shuffle {shuffle_id} for stage {stage_id}")
        return shuffle_id
    
    def shuffle_map_output(self, shuffle_id: str, map_id: int, 
                           data: List[Any], key_func: Callable = None) -> None:
        """Shuffle map output data"""
        if not key_func:
            key_func = lambda x: x if not isinstance(x, tuple) else x[0]
        
        partition_func = lambda x: hash(key_func(x)) % self.shuffle_manager.shuffle_data[shuffle_id].num_partitions
        
        self.shuffle_manager.write_map_output(shuffle_id, map_id, partition_func, data)
    
    def get_reduce_input(self, shuffle_id: str, partition_id: int) -> List[Any]:
        """Get shuffled data for reduce task"""
        reader = self.shuffle_manager.get_shuffle_reader(shuffle_id)
        return reader.get_partition(partition_id)
    
    def get_all_reduce_inputs(self, shuffle_id: str) -> Dict[int, List[Any]]:
        """Get all shuffled data for reduce stage"""
        reader = self.shuffle_manager.get_shuffle_reader(shuffle_id)
        return reader.get_all_partitions()
    
    def finish_shuffle(self, shuffle_id: str) -> None:
        """Finish shuffle operation"""
        self.active_shuffles.pop(shuffle_id, None)
        logger.info(f"Finished shuffle {shuffle_id}")


class Aggregator:
    """
    Aggregator for combining map outputs before shuffle
    """
    
    def __init__(self, key_func: Callable, merge_func: Callable):
        self.key_func = key_func
        self.merge_func = merge_func
    
    def aggregate(self, data: List[Any]) -> Dict[Any, Any]:
        """Aggregate data by key"""
        result = defaultdict(list)
        
        for item in data:
            key = self.key_func(item)
            result[key].append(item)
        
        aggregated = {}
        for key, values in result.items():
            aggregated[key] = values[0]
            for v in values[1:]:
                aggregated[key] = self.merge_func(aggregated[key], v)
        
        return aggregated


def create_partition_func(num_partitions: int, key_func: Callable = None) -> Callable:
    """Create partition function based on key"""
    def partition_func(item):
        if key_func:
            key = key_func(item)
        elif isinstance(item, tuple):
            key = item[0]
        else:
            key = item
        return hash(key) % num_partitions
    
    return partition_func