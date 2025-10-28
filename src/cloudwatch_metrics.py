import boto3
from datetime import datetime
import logging
from typing import Dict, Any, List
import time

class CloudWatchMetrics:
    """Send metrics to AWS CloudWatch for comprehensive monitoring"""
    
    def __init__(self, region: str, namespace: str = "DataProcessingPipeline"):
        self.client = boto3.client('cloudwatch', region_name=region)
        self.namespace = namespace
        self.metric_buffer = []
        self.buffer_size = 20
        self.last_flush = time.time()
    
    def send_pipeline_metrics(self, stats: Dict, data_type: str):
        """Send pipeline execution metrics to CloudWatch"""
        timestamp = datetime.utcnow()
        
        metrics = [
            {
                'MetricName': 'FilesProcessed',
                'Value': stats.get('total_processed', 0),
                'Unit': 'Count',
                'Timestamp': timestamp,
                'Dimensions': [
                    {'Name': 'DataType', 'Value': data_type},
                    {'Name': 'Pipeline', 'Value': 'DataProcessing'}
                ]
            },
            {
                'MetricName': 'SuccessRate',
                'Value': stats.get('success_rate', 0),
                'Unit': 'Percent',
                'Timestamp': timestamp,
                'Dimensions': [
                    {'Name': 'DataType', 'Value': data_type},
                    {'Name': 'Pipeline', 'Value': 'DataProcessing'}
                ]
            },
            {
                'MetricName': 'ProcessingTime',
                'Value': stats.get('processing_time', 0),
                'Unit': 'Seconds',
                'Timestamp': timestamp,
                'Dimensions': [
                    {'Name': 'DataType', 'Value': data_type},
                    {'Name': 'Pipeline', 'Value': 'DataProcessing'}
                ]
            },
            {
                'MetricName': 'FilesFailed',
                'Value': stats.get('failed', 0),
                'Unit': 'Count',
                'Timestamp': timestamp,
                'Dimensions': [
                    {'Name': 'DataType', 'Value': data_type},
                    {'Name': 'Pipeline', 'Value': 'DataProcessing'}
                ]
            }
        ]
        
        self._add_to_buffer(metrics)
    
    def send_system_metrics(self, system_info: Dict):
        """Send system resource metrics to CloudWatch"""
        timestamp = datetime.utcnow()
        
        metrics = [
            {
                'MetricName': 'MemoryUsage',
                'Value': system_info['memory']['used_percent'],
                'Unit': 'Percent',
                'Timestamp': timestamp,
                'Dimensions': [{'Name': 'Resource', 'Value': 'Memory'}]
            },
            {
                'MetricName': 'CPUUsage',
                'Value': system_info['cpu']['percent'],
                'Unit': 'Percent',
                'Timestamp': timestamp,
                'Dimensions': [{'Name': 'Resource', 'Value': 'CPU'}]
            },
            {
                'MetricName': 'DiskUsage',
                'Value': system_info['disk']['used_percent'],
                'Unit': 'Percent',
                'Timestamp': timestamp,
                'Dimensions': [{'Name': 'Resource', 'Value': 'Disk'}]
            }
        ]
        
        self._add_to_buffer(metrics)
    
    def send_error_metrics(self, error_report: Dict):
        """Send error metrics to CloudWatch"""
        timestamp = datetime.utcnow()
        
        metrics = [
            {
                'MetricName': 'TotalErrors',
                'Value': error_report['summary']['total_errors'],
                'Unit': 'Count',
                'Timestamp': timestamp,
                'Dimensions': [{'Name': 'ErrorType', 'Value': 'All'}]
            }
        ]
        
        # Add metrics for each error type
        for error_type, count in error_report['error_breakdown'].items():
            metrics.append({
                'MetricName': 'ErrorCount',
                'Value': count,
                'Unit': 'Count',
                'Timestamp': timestamp,
                'Dimensions': [{'Name': 'ErrorType', 'Value': error_type}]
            })
        
        self._add_to_buffer(metrics)
    
    def _add_to_buffer(self, metrics: List[Dict]):
        """Add metrics to buffer and flush if necessary"""
        self.metric_buffer.extend(metrics)
        
        # Flush if buffer is full or 5 minutes have passed
        if (len(self.metric_buffer) >= self.buffer_size or 
            time.time() - self.last_flush > 300):
            self._flush_buffer()
    
    def _flush_buffer(self):
        """Flush metrics buffer to CloudWatch"""
        if not self.metric_buffer:
            return
        
        try:
            # CloudWatch has a limit of 20 metrics per request
            for i in range(0, len(self.metric_buffer), 20):
                batch = self.metric_buffer[i:i + 20]
                
                self.client.put_metric_data(
                    Namespace=self.namespace,
                    MetricData=batch
                )
            
            logging.info(f"Sent {len(self.metric_buffer)} metrics to CloudWatch")
            self.metric_buffer.clear()
            self.last_flush = time.time()
            
        except Exception as e:
            logging.error(f"Failed to send CloudWatch metrics: {e}")
    
    def force_flush(self):
        """Force flush any remaining metrics"""
        self._flush_buffer()
