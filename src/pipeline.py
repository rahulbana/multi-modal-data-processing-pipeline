import concurrent.futures
import time
from typing import List, Dict, Tuple, Optional
import os

from .s3_manager import S3Manager
from .image_processor import ImageProcessor
from .audio_processor import AudioProcessor
from .video_processor import VideoProcessor
from .logger import StructuredLogger
from .resource_monitor import ResourceMonitor
from .config_validator import ConfigValidator
from .error_handler import PipelineErrorHandler
from .performance_optimizer import PerformanceOptimizer
from .cloudwatch_metrics import CloudWatchMetrics
from .cost_optimizer import CostOptimizer
from .security_manager import SecurityManager
from .ffmpeg_manager import FFmpegManager

class DataProcessingPipeline:
    """Main pipeline class orchestrating image, audio, and video processing workflow"""
    
    def __init__(self, config_path: str = "config/pipeline_config.yaml"):
        # Load and validate configuration
        self.config, config_errors = ConfigValidator.validate_and_load_config(config_path)
        if not self.config:
            raise Exception(f"Configuration validation failed: {', '.join(config_errors)}")
        
        # Initialize components
        self.logger = StructuredLogger(config_path)
        self.s3_manager = S3Manager(self.logger, self.config)
        self.image_processor = ImageProcessor(self.logger, self.config)
        self.audio_processor = AudioProcessor(self.logger, self.config)
        self.video_processor = VideoProcessor(self.logger, self.config)
        self.resource_monitor = ResourceMonitor(
            memory_threshold_gb=self.config['pipeline']['memory_threshold_gb']
        )
        self.error_handler = PipelineErrorHandler()
        self.performance_optimizer = PerformanceOptimizer()
        self.cloudwatch_metrics = CloudWatchMetrics(
            self.config['aws']['region'],
            self.config['monitoring']['cloudwatch_namespace']
        )
        self.cost_optimizer = CostOptimizer()
        self.security_manager = SecurityManager()
        
        # Apply performance optimizations
        self.performance_optimizer.optimize_opencv_settings()
        
        # Check FFmpeg availability
        if not FFmpegManager.check_ffmpeg_available():
            self.logger.warning(
                "FFmpeg is not available. Audio extraction from videos will be disabled.",
                extra_data={'component': 'video_processor'}
            )
        
        # Pipeline statistics
        self.stats = {
            'total_processed': 0,
            'successful': 0,
            'failed': 0,
            'skipped': 0,
            'image_processed': 0,
            'audio_processed': 0,
            'video_processed': 0,
            'start_time': None,
            'end_time': None,
            'estimated_cost': 0.0,
            'average_file_size_mb': 0.0
        }
        
        self.file_sizes = []  # Track file sizes for statistics
        
    def run(self, data_types: Optional[List[str]] = None, prefix: Optional[str] = None) -> Dict:
        """Execute the complete data processing pipeline with enhanced monitoring"""
        self.stats['start_time'] = time.time()
        
        try:
            self.logger.info("Starting enhanced data processing pipeline")
            
            # Start resource monitoring
            self.resource_monitor.start_monitoring(interval=60)
            
            # Log initial system state
            system_health = self.resource_monitor.get_system_health_report()
            self.logger.info("Initial system health", extra_data=system_health)
            
            # Validate S3 access and security
            if not self._validate_s3_access_and_security():
                raise Exception("S3 access validation failed")
            
            # Use configured data types if not specified
            if data_types is None:
                data_types = self.config['pipeline']['data_types']
            
            # Process each data type
            total_files_processed = 0
            for data_type in data_types:
                files_processed = self._process_data_type(data_type, prefix)
                total_files_processed += files_processed
            
            # Calculate final statistics
            self._calculate_final_statistics()
            
            # Send final metrics
            if self.config['monitoring']['send_metrics']:
                for data_type in data_types:
                    self.cloudwatch_metrics.send_pipeline_metrics(self.stats, data_type)
                
                # Send system metrics
                system_info = self.performance_optimizer.get_system_performance_report()
                self.cloudwatch_metrics.send_system_metrics(system_info)
                
                # Send error metrics
                error_report = self.error_handler.get_error_report()
                self.cloudwatch_metrics.send_error_metrics(error_report)
                
                # Force flush any remaining metrics
                self.cloudwatch_metrics.force_flush()
            
            # Generate reports
            self._generate_reports(total_files_processed)
            
            return self.stats
            
        except Exception as e:
            self.logger.error(f"Pipeline execution failed: {str(e)}")
            
            # Send error metrics even on failure
            if self.config['monitoring']['send_metrics']:
                error_report = self.error_handler.get_error_report()
                self.cloudwatch_metrics.send_error_metrics(error_report)
                self.cloudwatch_metrics.force_flush()
            
            raise
        
        finally:
            # Stop resource monitoring
            self.resource_monitor.stop_monitoring()
            
            # Log final resource usage
            final_health = self.resource_monitor.get_system_health_report()
            self.logger.info("Final system health", extra_data=final_health)
    
    def _process_data_type(self, data_type: str, prefix: Optional[str] = None) -> int:
        """Process files of specific data type with resource-aware batching"""
        try:
            # Get list of files to process
            files_to_process = self.s3_manager.list_files(data_type, prefix)
            self.logger.info(
                f"Found {len(files_to_process)} {data_type} files to process",
                extra_data={'data_type': data_type, 'file_count': len(files_to_process)}
            )
            
            if not files_to_process:
                return 0
            
            # Calculate optimal batch size based on current resources
            available_memory_gb = self.resource_monitor.get_memory_info()['available_gb']
            optimal_batch_size = self.performance_optimizer.get_optimal_batch_size(
                data_type, available_memory_gb
            )
            
            # Use configuration batch size as maximum, optimal as actual
            config_batch_size = self.config['pipeline']['batch_size']
            actual_batch_size = min(optimal_batch_size, config_batch_size)
            
            self.logger.info(
                f"Using batch size {actual_batch_size} for {data_type} processing",
                extra_data={
                    'data_type': data_type,
                    'optimal_batch_size': optimal_batch_size,
                    'config_batch_size': config_batch_size,
                    'available_memory_gb': available_memory_gb
                }
            )
            
            # Process files in optimized batches
            files_processed = self._process_optimized_batch(files_to_process, data_type, actual_batch_size)
            
            return files_processed
            
        except Exception as e:
            self.logger.error(f"Failed to process {data_type} files: {str(e)}")
            self.error_handler.handle_error(e, f"Processing {data_type} files")
            return 0
    
    def _process_optimized_batch(self, file_keys: List[str], data_type: str, batch_size: int) -> int:
        """Process files in optimized batches with resource monitoring"""
        files_processed = 0
        max_workers = self.config['pipeline']['max_workers']
        
        for i in range(0, len(file_keys), batch_size):
            batch = file_keys[i:i + batch_size]
            batch_number = i // batch_size + 1
            
            self.logger.info(
                f"Processing {data_type} batch {batch_number}",
                extra_data={
                    'data_type': data_type,
                    'batch_number': batch_number,
                    'batch_size': len(batch),
                    'total_batches': (len(file_keys) + batch_size - 1) // batch_size
                }
            )
            
            # Check system resources before processing batch
            if not self._check_system_resources():
                self.logger.warning(
                    "Insufficient system resources, paging batch processing",
                    extra_data=self.resource_monitor.get_system_health_report()
                )
                time.sleep(30)  # Wait for resources to potentially free up
                continue
            
            with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
                futures = {
                    executor.submit(self._process_single_file, key, data_type): key 
                    for key in batch
                }
                
                for future in concurrent.futures.as_completed(futures):
                    key = futures[future]
                    try:
                        success, file_size = future.result()
                        if success:
                            self.stats['successful'] += 1
                            self.stats[f'{data_type}_processed'] += 1
                            files_processed += 1
                        else:
                            self.stats['failed'] += 1
                        
                        # Track file size for statistics
                        if file_size:
                            self.file_sizes.append(file_size)
                            
                    except Exception as e:
                        self.logger.error(f"Unexpected error processing {key}: {str(e)}")
                        self.stats['failed'] += 1
            
            self.stats['total_processed'] += len(batch)
            
            # Send periodic metrics
            if (batch_number % 5 == 0) and self.config['monitoring']['send_metrics']:
                self.cloudwatch_metrics.send_pipeline_metrics(self.stats, data_type)
            
            self.logger.info(
                f"Batch {batch_number} completed",
                extra_data={
                    'data_type': data_type,
                    'batch_stats': {
                        'processed': len(batch),
                        'successful': self.stats['successful'],
                        'failed': self.stats['failed'],
                        'success_rate': self.error_handler.get_success_rate(self.stats['total_processed'])
                    }
                }
            )
        
        return files_processed
    
    def _process_single_file(self, file_key: str, data_type: str) -> Tuple[bool, Optional[int]]:
        """Process a single file with comprehensive error handling and resource management"""
        retry_attempts = self.config['pipeline']['retry_attempts']
        retry_delay = self.config['pipeline']['retry_delay']
        file_size = None
        
        for attempt in range(retry_attempts + 1):  # +1 for the initial attempt
            try:
                # Check system resources before processing
                if not self.resource_monitor.check_memory_usage():
                    self.logger.warning(
                        f"Insufficient memory for processing, skipping {file_key}",
                        extra_data=self.resource_monitor.get_memory_info()
                    )
                    return False, file_size
                
                # Download file
                file_data = self.s3_manager.download_file(file_key)
                if file_data is None:
                    continue
                
                file_size = len(file_data)
                file_size_gb = file_size / (1024 ** 3)
                
                # Security validation
                if not self._validate_file_security(file_data, file_key, data_type):
                    self.logger.warning(f"Security validation failed for {file_key}")
                    self.stats['skipped'] += 1
                    return False, file_size
                
                # Cost validation
                if not self.cost_optimizer.should_process_file(file_key, file_size):
                    self.logger.warning(f"Cost threshold exceeded for {file_key}")
                    self.stats['skipped'] += 1
                    return False, file_size
                
                # File size validation
                max_file_size_gb = self.config['pipeline']['max_file_size_gb']
                if file_size_gb > max_file_size_gb:
                    self.logger.warning(
                        f"File {file_key} exceeds size limit ({file_size_gb:.2f}GB > {max_file_size_gb}GB)"
                    )
                    self.stats['skipped'] += 1
                    return False, file_size
                
                # Validate file format and integrity
                if not self._validate_file(file_data, file_key, data_type):
                    self.logger.warning(f"File validation failed for {file_key}")
                    self.stats['skipped'] += 1
                    return False, file_size
                
                # Process file based on type with timing
                start_time = time.time()
                success = False
                
                if data_type == 'image':
                    processed_data = self.image_processor.process_image(file_data, file_key)
                    if processed_data:
                        success = self.s3_manager.upload_processed_file(processed_data, file_key, data_type)
                
                elif data_type == 'audio':
                    processed_data = self.audio_processor.process_audio(file_data, file_key)
                    if processed_data:
                        success = self.s3_manager.upload_processed_file(processed_data, file_key, data_type)
                        # Extract features if configured
                        if success and self.config['audio_processing'].get('extract_features', False):
                            features = self.audio_processor.extract_audio_features(file_data, file_key)
                            if features:
                                self.s3_manager.upload_features_metadata(features, file_key, data_type)
                
                elif data_type == 'video':
                    # Set memory limit for video processing
                    self.resource_monitor.set_memory_limit(4.0)  # 4GB limit
                    processed_data = self.video_processor.process_video(file_data, file_key)
                    if processed_data:
                        success = self.s3_manager.upload_video_artifacts(file_key, processed_data)
                
                processing_time = time.time() - start_time
                
                # Log processing metrics
                self.logger.log_processing_metrics(
                    data_type, file_key, processing_time, file_size, success
                )
                
                # Track estimated cost
                if success:
                    cost = self.cost_optimizer.estimate_processing_cost(file_size_gb, data_type)
                    self.stats['estimated_cost'] += cost
                
                return success, file_size
                
            except Exception as e:
                error_action = self.error_handler.handle_error(e, f"Processing {data_type} file", file_key, data_type)
                
                if error_action == "retry" and attempt < retry_attempts:
                    self.logger.info(f"Retrying {file_key} (attempt {attempt + 1}/{retry_attempts})")
                    time.sleep(retry_delay)
                    continue
                elif error_action == "skip":
                    return False, file_size
                else:
                    return False, file_size
        
        return False, file_size
    
    def _validate_s3_access_and_security(self) -> bool:
        """Validate access to all required S3 buckets and security settings"""
        try:
            source_access, dest_access, log_access = self.s3_manager.check_bucket_access()
            
            if not all([source_access, dest_access, log_access]):
                self.logger.error(
                    "S3 bucket access validation failed",
                    extra_data={
                        'source_bucket': source_access,
                        'destination_bucket': dest_access,
                        'log_bucket': log_access
                    }
                )
                return False
            
            # Check bucket encryption if configured
            if self.config['security']['validate_s3_encryption']:
                buckets = [
                    self.config['aws']['source_bucket'],
                    self.config['aws']['destination_bucket'],
                    self.config['aws']['log_bucket']
                ]
                
                security_report = self.security_manager.get_security_report(
                    self.s3_manager.s3_client, buckets, 0
                )
                
                self.logger.info(
                    "S3 security validation completed",
                    extra_data=security_report
                )
            
            self.logger.info("S3 access and security validation successful")
            return True
            
        except Exception as e:
            self.logger.error(f"S3 access validation error: {str(e)}")
            return False
    
    def _check_system_resources(self) -> bool:
        """Check if system has sufficient resources for processing"""
        # Check memory
        if not self.resource_monitor.check_memory_usage():
            return False
        
        # Check disk space (at least 10% free)
        disk_info = self.resource_monitor.get_disk_info()
        if disk_info['percent_used'] > 90:
            return False
        
        return True
    
    def _validate_file_security(self, file_data: bytes, file_key: str, data_type: str) -> bool:
        """Validate file security before processing"""
        # Sanitize filename
        if self.config['security']['sanitize_filenames']:
            sanitized_key = self.security_manager.sanitize_filename(
                file_key, self.config['security']['max_filename_length']
            )
            if sanitized_key != file_key:
                self.logger.warning(f"Filename sanitized: {file_key} -> {sanitized_key}")
        
        # Validate file extension
        if data_type == 'image':
            allowed_extensions = self.config['image_processing']['supported_formats']
        elif data_type == 'audio':
            allowed_extensions = self.config['audio_processing']['supported_formats']
        elif data_type == 'video':
            allowed_extensions = self.config['video_processing']['supported_formats']
        else:
            allowed_extensions = []
        
        if not self.security_manager.validate_file_extension(file_key, allowed_extensions):
            self.logger.warning(f"Invalid file extension for {file_key}")
            return False
        
        # Basic malicious pattern scanning (can be extended)
        if data_type in ['image', 'audio']:  # Skip video for performance
            is_safe, safety_message = self.security_manager.scan_for_malicious_patterns(file_data, file_key)
            if not is_safe:
                self.logger.warning(f"Security scan failed for {file_key}: {safety_message}")
                return False
        
        return True
    
    def _validate_file(self, file_data: bytes, file_key: str, data_type: str) -> bool:
        """Validate file integrity based on type"""
        if data_type == 'image':
            return self.image_processor.validate_image(file_data)
        elif data_type == 'audio':
            return self.audio_processor.validate_audio(file_data, file_key)
        elif data_type == 'video':
            return self.video_processor.validate_video(file_data, file_key)
        return False
    
    def _calculate_final_statistics(self):
        """Calculate final pipeline statistics"""
        self.stats['end_time'] = time.time()
        self.stats['processing_time'] = self.stats['end_time'] - self.stats['start_time']
        
        # Calculate success rate
        if self.stats['total_processed'] > 0:
            self.stats['success_rate'] = (self.stats['successful'] / self.stats['total_processed']) * 100
        else:
            self.stats['success_rate'] = 0.0
        
        # Calculate average file size
        if self.file_sizes:
            total_size_bytes = sum(self.file_sizes)
            self.stats['average_file_size_mb'] = (total_size_bytes / len(self.file_sizes)) / (1024 * 1024)
        else:
            self.stats['average_file_size_mb'] = 0.0
    
    def _generate_reports(self, total_files_processed: int):
        """Generate comprehensive reports"""
        # Error report
        error_report = self.error_handler.get_error_report()
        self.logger.info("Pipeline Error Report", extra_data=error_report)
        
        # Cost optimization recommendations
        cost_recommendations = self.cost_optimizer.get_cost_saving_recommendations(self.stats)
        self.logger.info("Cost Optimization Report", extra_data=cost_recommendations)
        
        # Security report
        buckets = [
            self.config['aws']['source_bucket'],
            self.config['aws']['destination_bucket'],
            self.config['aws']['log_bucket']
        ]
        security_report = self.security_manager.get_security_report(
            self.s3_manager.s3_client, buckets, total_files_processed
        )
        self.logger.info("Security Report", extra_data=security_report)
        
        # Final pipeline statistics
        self.logger.info(
            "Pipeline execution completed",
            extra_data={
                'summary': {
                    'total_processed': self.stats['total_processed'],
                    'successful': self.stats['successful'],
                    'failed': self.stats['failed'],
                    'skipped': self.stats['skipped'],
                    'success_rate': self.stats['success_rate'],
                    'processing_time_seconds': self.stats['processing_time'],
                    'estimated_cost_usd': round(self.stats['estimated_cost'], 4)
                },
                'breakdown': {
                    'images_processed': self.stats['image_processed'],
                    'audio_processed': self.stats['audio_processed'],
                    'video_processed': self.stats['video_processed'],
                    'average_file_size_mb': round(self.stats['average_file_size_mb'], 2)
                }
            }
        )
    
    def upload_daily_logs(self):
        """Upload previous day's logs to S3"""
        self.logger.upload_logs_to_s3()
