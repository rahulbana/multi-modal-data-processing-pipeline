import logging
import boto3
import os
from datetime import datetime, timedelta
from typing import Optional, Dict, Any
import yaml
import psutil

class StructuredLogger:
    """Enhanced logger with structured logging for better analysis"""
    
    def __init__(self, config_path: str = "config/pipeline_config.yaml"):
        self.config = self._load_config(config_path)
        self.logger = None
        self.s3_client = None
        self._setup_logger()
    
    def _load_config(self, config_path: str) -> dict:
        """Load configuration from YAML file"""
        try:
            with open(config_path, 'r') as file:
                return yaml.safe_load(file)
        except Exception as e:
            raise Exception(f"Failed to load config: {str(e)}")
    
    def _setup_logger(self):
        """Initialize logger with file and console handlers"""
        try:
            # Create logger
            self.logger = logging.getLogger('DataPipeline')
            self.logger.setLevel(getattr(logging, self.config['logging']['level']))
            
            # Create formatter
            formatter = logging.Formatter(self.config['logging']['format'])
            
            # Console handler
            console_handler = logging.StreamHandler()
            console_handler.setFormatter(formatter)
            self.logger.addHandler(console_handler)
            
            # File handler
            log_path = self.config['logging']['local_log_path']
            os.makedirs(log_path, exist_ok=True)
            file_handler = logging.FileHandler(
                f"{log_path}/pipeline_{datetime.now().strftime('%Y%m%d')}.log"
            )
            file_handler.setFormatter(formatter)
            self.logger.addHandler(file_handler)
            
            # Initialize S3 client for log uploads
            self.s3_client = boto3.client('s3', region_name=self.config['aws']['region'])
            
        except Exception as e:
            raise Exception(f"Logger setup failed: {str(e)}")
    
    def info(self, message: str, extra_data: Optional[Dict[str, Any]] = None):
        """Log info level messages with structured data"""
        full_message = self._format_message(message, extra_data)
        self.logger.info(full_message)
    
    def error(self, message: str, extra_data: Optional[Dict[str, Any]] = None):
        """Log error level messages with structured data"""
        full_message = self._format_message(message, extra_data)
        self.logger.error(full_message)
    
    def warning(self, message: str, extra_data: Optional[Dict[str, Any]] = None):
        """Log warning level messages with structured data"""
        full_message = self._format_message(message, extra_data)
        self.logger.warning(full_message)
    
    def _format_message(self, message: str, extra_data: Optional[Dict[str, Any]] = None) -> str:
        """Format log message with extra data"""
        if extra_data:
            return f"{message} | {extra_data}"
        return message
    
    def log_processing_metrics(self, data_type: str, file_key: str, 
                             processing_time: float, file_size: int, success: bool):
        """Log structured processing metrics"""
        self.info(
            "File processing completed",
            extra_data={
                "data_type": data_type,
                "file_key": file_key,
                "processing_time_seconds": processing_time,
                "file_size_bytes": file_size,
                "success": success,
                "timestamp": datetime.now().isoformat()
            }
        )
    
    def log_system_metrics(self):
        """Log system resource metrics"""
        self.info(
            "System metrics",
            extra_data={
                "cpu_percent": psutil.cpu_percent(),
                "memory_usage_gb": psutil.virtual_memory().used / (1024 ** 3),
                "disk_usage_percent": psutil.disk_usage('/').percent,
                "timestamp": datetime.now().isoformat()
            }
        )
    
    def upload_logs_to_s3(self, date: Optional[str] = None):
        """Upload previous day's logs to S3"""
        try:
            if date is None:
                date = (datetime.now() - timedelta(days=1)).strftime('%Y%m%d')
            
            log_path = self.config['logging']['local_log_path']
            log_file = f"{log_path}/pipeline_{date}.log"
            
            if os.path.exists(log_file):
                s3_key = f"logs/pipeline_{date}.log"
                self.s3_client.upload_file(
                    log_file, 
                    self.config['aws']['log_bucket'], 
                    s3_key
                )
                self.info(f"Successfully uploaded log file to S3: {s3_key}")
            else:
                self.warning(f"Log file not found for date: {date}")
                
        except Exception as e:
            self.error(f"Failed to upload logs to S3: {str(e)}")
            raise
