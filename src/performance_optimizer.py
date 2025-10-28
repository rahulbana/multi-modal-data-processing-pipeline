import cv2
import psutil
from typing import Dict, Any
import logging

class PerformanceOptimizer:
    """Optimize processing performance through various techniques"""
    
    @staticmethod
    def optimize_opencv_settings():
        """Optimize OpenCV settings for better performance"""
        try:
            # Enable optimized code
            cv2.setUseOptimized(True)
            
            # Set number of threads (0 = use all available cores)
            cv2.setNumThreads(0)
            
            logging.info("OpenCV optimization settings applied")
        except Exception as e:
            logging.warning(f"Could not optimize OpenCV settings: {e}")
    
    @staticmethod
    def get_optimal_batch_size(data_type: str, available_memory_gb: float) -> int:
        """Calculate optimal batch size based on available memory and data type"""
        base_batch_sizes = {
            'image': 100,
            'audio': 50,
            'video': 10
        }
        
        memory_multipliers = {
            'image': 0.1,   # 0.1 GB per image batch
            'audio': 0.5,   # 0.5 GB per audio batch  
            'video': 2.0    # 2.0 GB per video batch
        }
        
        base_size = base_batch_sizes.get(data_type, 10)
        memory_per_batch = memory_multipliers.get(data_type, 1.0)
        
        # Calculate based on available memory (use 70% for safety)
        memory_based_size = int((available_memory_gb * 0.7) / memory_per_batch)
        
        return min(base_size, memory_based_size)
    
    @staticmethod
    def should_process_video(video_path: str, max_duration: int = 300) -> bool:
        """Check if video should be processed based on duration/size"""
        try:
            cap = cv2.VideoCapture(video_path)
            fps = cap.get(cv2.CAP_PROP_FPS)
            frame_count = cap.get(cv2.CAP_PROP_FRAME_COUNT)
            duration = frame_count / fps if fps > 0 else 0
            cap.release()
            
            return duration <= max_duration  # Skip videos longer than max_duration
        except:
            return False
    
    @staticmethod
    def optimize_ffmpeg_command(base_command: list) -> list:
        """Optimize FFmpeg command for better performance"""
        optimized_command = base_command.copy()
        
        # Add performance optimizations
        performance_flags = [
            '-threads', '0',  # Use all available threads
            '-preset', 'fast',  # Faster encoding preset
            '-tune', 'fastdecode'  # Optimize for fast decoding
        ]
        
        # Insert after input file
        try:
            input_index = optimized_command.index('-i') + 2
            optimized_command[input_index:input_index] = performance_flags
        except ValueError:
            # If -i not found, append to end
            optimized_command.extend(performance_flags)
        
        return optimized_command
    
    @staticmethod
    def get_system_performance_report() -> Dict[str, Any]:
        """Generate system performance report"""
        memory = psutil.virtual_memory()
        disk = psutil.disk_usage('/')
        
        return {
            'cpu': {
                'percent': psutil.cpu_percent(interval=1),
                'cores': psutil.cpu_count(logical=False),
                'threads': psutil.cpu_count(logical=True)
            },
            'memory': {
                'total_gb': memory.total / (1024 ** 3),
                'available_gb': memory.available / (1024 ** 3),
                'used_percent': memory.percent
            },
            'disk': {
                'total_gb': disk.total / (1024 ** 3),
                'free_gb': disk.free / (1024 ** 3),
                'used_percent': disk.percent
            },
            'network': {
                'io_counters': dict(psutil.net_io_counters()._asdict()) if hasattr(psutil, 'net_io_counters') else {}
            }
        }
    
    @staticmethod
    def estimate_processing_time(file_size_mb: float, data_type: str) -> float:
        """Estimate processing time based on file size and type"""
        # Base processing speeds (MB per second)
        processing_speeds = {
            'image': 10.0,   # 10 MB/s
            'audio': 5.0,    # 5 MB/s
            'video': 1.0     # 1 MB/s
        }
        
        speed = processing_speeds.get(data_type, 1.0)
        return file_size_mb / speed
