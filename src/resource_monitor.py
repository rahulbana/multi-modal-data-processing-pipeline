import psutil
import resource
import logging
from typing import Optional, Dict
import threading
import time

class ResourceMonitor:
    """Monitor and manage system resources with real-time tracking"""
    
    def __init__(self, memory_threshold_gb: float = 8.0):
        self.memory_threshold_gb = memory_threshold_gb
        self.memory_usage_history = []
        self.monitoring = False
        self.monitor_thread = None
        
    def start_monitoring(self, interval: int = 30):
        """Start background resource monitoring"""
        self.monitoring = True
        self.monitor_thread = threading.Thread(
            target=self._monitor_resources, 
            args=(interval,),
            daemon=True
        )
        self.monitor_thread.start()
        logging.info("Resource monitoring started")
    
    def stop_monitoring(self):
        """Stop resource monitoring"""
        self.monitoring = False
        if self.monitor_thread:
            self.monitor_thread.join(timeout=5)
        logging.info("Resource monitoring stopped")
    
    def _monitor_resources(self, interval: int):
        """Background resource monitoring thread"""
        while self.monitoring:
            try:
                memory_info = self.get_memory_info()
                self.memory_usage_history.append(memory_info)
                
                # Keep only last 100 readings
                if len(self.memory_usage_history) > 100:
                    self.memory_usage_history.pop(0)
                
                time.sleep(interval)
            except Exception as e:
                logging.error(f"Resource monitoring error: {e}")
    
    def check_memory_usage(self) -> bool:
        """Check if system has enough memory for processing"""
        available_gb = psutil.virtual_memory().available / (1024 ** 3)
        return available_gb > self.memory_threshold_gb
    
    def set_memory_limit(self, memory_gb: float):
        """Set memory limit for current process"""
        try:
            soft, hard = resource.getrlimit(resource.RLIMIT_AS)
            memory_bytes = int(memory_gb * 1024 ** 3)
            resource.setrlimit(resource.RLIMIT_AS, (memory_bytes, hard))
            logging.info(f"Set memory limit to {memory_gb}GB")
        except (ValueError, resource.error) as e:
            logging.warning(f"Could not set memory limit: {e}")
    
    def get_memory_info(self) -> Dict:
        """Get detailed memory information"""
        memory = psutil.virtual_memory()
        return {
            'timestamp': time.time(),
            'total_gb': memory.total / (1024 ** 3),
            'available_gb': memory.available / (1024 ** 3),
            'used_gb': memory.used / (1024 ** 3),
            'percent_used': memory.percent
        }
    
    def get_cpu_info(self) -> Dict:
        """Get CPU utilization information"""
        return {
            'timestamp': time.time(),
            'cpu_percent': psutil.cpu_percent(interval=1),
            'load_average': psutil.getloadavg() if hasattr(psutil, 'getloadavg') else None
        }
    
    def get_disk_info(self) -> Dict:
        """Get disk usage information"""
        disk = psutil.disk_usage('/')
        return {
            'timestamp': time.time(),
            'total_gb': disk.total / (1024 ** 3),
            'free_gb': disk.free / (1024 ** 3),
            'used_gb': disk.used / (1024 ** 3),
            'percent_used': disk.percent
        }
    
    def get_system_health_report(self) -> Dict:
        """Generate comprehensive system health report"""
        return {
            'memory': self.get_memory_info(),
            'cpu': self.get_cpu_info(),
            'disk': self.get_disk_info(),
            'memory_history': self.memory_usage_history[-10:]  # Last 10 readings
        }
    
    def estimate_processing_capacity(self, data_type: str) -> int:
        """Estimate how many files can be processed based on available resources"""
        available_memory_gb = psutil.virtual_memory().available / (1024 ** 3)
        
        if data_type == 'video':
            memory_per_file = 2.0  # GB per video file
        elif data_type == 'audio':
            memory_per_file = 0.5  # GB per audio file
        else:  # image
            memory_per_file = 0.1  # GB per image file
        
        # Use 80% of available memory for safety
        safe_memory = available_memory_gb * 0.8
        return max(1, int(safe_memory / memory_per_file))
