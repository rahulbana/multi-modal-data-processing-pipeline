from typing import Dict
import logging

class PipelineErrorHandler:
    """Handle pipeline errors and implement recovery strategies"""
    
    def __init__(self):
        self.error_counts = {}
    
    def handle_error(self, error: Exception, context: str, file_key: str = None) -> str:
        """Handle different types of errors with appropriate strategies"""
        error_type = type(error).__name__
        self.error_counts[error_type] = self.error_counts.get(error_type, 0) + 1
        
        error_id = f"{error_type}_{len(self.error_counts)}"
        
        if isinstance(error, MemoryError):
            logging.error(f"Memory error {error_id} in {context}: {str(error)}")
            return "skip"  # Skip this file
            
        elif isinstance(error, (IOError, OSError)):
            logging.error(f"I/O error {error_id} in {context}: {str(error)}")
            return "retry"  # Retry the operation
            
        elif isinstance(error, ValueError):
            logging.error(f"Value error {error_id} in {context}: {str(error)}")
            return "skip"  # Skip invalid file
            
        else:
            logging.error(f"Unexpected error {error_id} in {context}: {str(error)}")
            return "fail"  # Critical failure
    
    def get_error_report(self) -> Dict:
        """Generate error report for monitoring"""
        total_errors = sum(self.error_counts.values())
        success_rate = 0  # This would be calculated based on total processed and errors
        return {
            "total_errors": total_errors,
            "error_breakdown": self.error_counts,
            "success_rate": success_rate
        }
