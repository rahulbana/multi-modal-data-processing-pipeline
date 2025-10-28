import cv2
import psutil

class VideoProcessingOptimizer:
    """Optimize video processing performance"""
    
    @staticmethod
    def optimize_opencv_settings():
        """Optimize OpenCV settings for better performance"""
        # Use faster but less accurate resizing
        cv2.setUseOptimized(True)
        # Set number of threads (use all available cores)
        cv2.setNumThreads(0)
    
    @staticmethod
    def should_process_video(video_path: str, max_duration: int = 300) -> bool:
        """Check if video should be processed based on duration/size"""
        cap = cv2.VideoCapture(video_path)
        fps = cap.get(cv2.CAP_PROP_FPS)
        frame_count = cap.get(cv2.CAP_PROP_FRAME_COUNT)
        duration = frame_count / fps if fps > 0 else 0
        cap.release()
        
        return duration <= max_duration  # Skip videos longer than 5 minutes
    
    @staticmethod
    def get_optimal_batch_size(available_memory_gb: float) -> int:
        """Calculate optimal batch size based on available memory"""
        if available_memory_gb > 16:
            return 50
        elif available_memory_gb > 8:
            return 25
        else:
            return 10
