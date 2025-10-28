import logging
from typing import Dict, Any, Optional
from datetime import datetime
import traceback

class PipelineErrorHandler:
    """Comprehensive error handling and recovery strategies"""
    
    def __init__(self):
        self.error_counts = {}
        self.error_contexts = {}
        self.recovery_attempts = {}
        
    def handle_error(self, error: Exception, context: str, file_key: str = None, 
                   data_type: str = None) -> str:
        """Handle different types of errors with appropriate recovery strategies"""
        error_type = type(error).__name__
        error_message = str(error)
        
        # Track error statistics
        self.error_counts[error_type] = self.error_counts.get(error_type, 0) + 1
        
        error_id = f"{error_type}_{len(self.error_counts)}"
        
        # Store error context for debugging
        self.error_contexts[error_id] = {
            'timestamp': datetime.now().isoformat(),
            'context': context,
            'file_key': file_key,
            'data_type': data_type,
            'error_message': error_message,
            'traceback': traceback.format_exc()
        }
        
        # Determine recovery strategy based on error type
        if isinstance(error, MemoryError):
            logging.error(f"Memory error {error_id} in {context}: {error_message}")
            return "skip"  # Skip this file, cannot recover
            
        elif isinstance(error, (IOError, OSError)):
            logging.error(f"I/O error {error_id} in {context}: {error_message}")
            return "retry"  # Retry the operation
            
        elif isinstance(error, ValueError):
            logging.error(f"Value error {error_id} in {context}: {error_message}")
            return "skip"  # Skip invalid file
            
        elif isinstance(error, TimeoutError):
            logging.error(f"Timeout error {error_id} in {context}: {error_message}")
            return "retry"  # Retry with longer timeout
            
        else:
            logging.error(f"Unexpected error {error_id} in {context}: {error_message}")
            return "fail"  # Critical failure that may stop pipeline
    
    def should_retry_operation(self, operation: str, max_attempts: int = 3) -> bool:
        """Check if an operation should be retried based on previous failures"""
        current_attempts = self.recovery_attempts.get(operation, 0)
        if current_attempts < max_attempts:
            self.recovery_attempts[operation] = current_attempts + 1
            return True
        return False
    
    def record_successful_operation(self, operation: str):
        """Record successful operation to reset retry counter"""
        if operation in self.recovery_attempts:
            del self.recovery_attempts[operation]
    
    def get_error_report(self) -> Dict[str, Any]:
        """Generate comprehensive error report for monitoring"""
        total_errors = sum(self.error_counts.values())
        
        return {
            "summary": {
                "total_errors": total_errors,
                "unique_error_types": len(self.error_counts),
                "timestamp": datetime.now().isoformat()
            },
            "error_breakdown": self.error_counts,
            "recovery_attempts": self.recovery_attempts,
            "recent_errors": dict(list(self.error_contexts.items())[-10:])  # Last 10 errors
        }
    
    def get_success_rate(self, total_processed: int) -> float:
        """Calculate success rate based on total processed and errors"""
        if total_processed == 0:
            return 0.0
        
        total_errors = sum(self.error_counts.values())
        successful = total_processed - total_errors
        return (successful / total_processed) * 100 if total_processed > 0 else 0.0
    
    def reset_counters(self):
        """Reset error counters for new pipeline run"""
        self.error_counts.clear()
        self.error_contexts.clear()
        self.recovery_attempts.clear()
    
    def get_critical_errors(self) -> Dict[str, Any]:
        """Get critical errors that require immediate attention"""
        critical_error_types = ['MemoryError', 'OSError', 'TimeoutError']
        critical_errors = {}
        
        for error_type in critical_error_types:
            if error_type in self.error_counts and self.error_counts[error_type] > 0:
                critical_errors[error_type] = self.error_counts[error_type]
        
        return critical_errors
