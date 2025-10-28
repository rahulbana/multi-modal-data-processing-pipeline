from typing import Dict, Optional
import logging

class CostOptimizer:
    """Optimize AWS costs for data processing operations"""
    
    # AWS pricing (example rates, should be updated with actual rates)
    PRICING = {
        's3': {
            'storage': 0.023,  # per GB per month
            'requests': 0.0004,  # per 1000 requests
            'data_transfer': 0.09  # per GB transferred
        },
        'ec2': {
            'c5.large': 0.085,  # per hour
            'c5.xlarge': 0.17,
            'c5.2xlarge': 0.34
        },
        'cloudwatch': {
            'metrics': 0.30,  # per metric per month
            'logs': 0.50  # per GB ingested
        }
    }
    
    @staticmethod
    def estimate_processing_cost(file_size_gb: float, data_type: str, 
                               instance_type: str = 'c5.xlarge') -> float:
        """Estimate processing cost based on file size and type"""
        # Processing time estimates (hours per GB)
        processing_times = {
            'image': 0.001,  # 3.6 seconds per GB
            'audio': 0.01,   # 36 seconds per GB
            'video': 0.1     # 6 minutes per GB
        }
        
        s3_cost_per_gb = CostOptimizer.PRICING['s3']['storage']
        ec2_cost_per_hour = CostOptimizer.PRICING['ec2'].get(instance_type, 0.17)
        data_transfer_cost = CostOptimizer.PRICING['s3']['data_transfer']
        
        processing_time_hours = file_size_gb * processing_times.get(data_type, 0.1)
        
        # S3 costs (storage + transfer)
        s3_storage_cost = file_size_gb * s3_cost_per_gb / 720  # Assuming 1 hour storage
        s3_transfer_cost = file_size_gb * data_transfer_cost * 2  # Input + output
        
        # EC2 cost
        ec2_cost = processing_time_hours * ec2_cost_per_hour
        
        total_cost = s3_storage_cost + s3_transfer_cost + ec2_cost
        
        logging.debug(f"Cost estimate for {data_type} ({file_size_gb}GB): ${total_cost:.6f}")
        
        return total_cost
    
    @staticmethod
    def should_process_file(file_key: str, file_size: int, max_cost: float = 1.0) -> bool:
        """Decide whether to process file based on cost estimation"""
        file_size_gb = file_size / (1024 ** 3)
        
        # Determine data type from file extension
        if any(file_key.lower().endswith(ext) for ext in ['.mp4', '.avi', '.mov', '.mkv']):
            data_type = 'video'
        elif any(file_key.lower().endswith(ext) for ext in ['.mp3', '.wav', '.flac', '.m4a']):
            data_type = 'audio'
        else:
            data_type = 'image'
        
        estimated_cost = CostOptimizer.estimate_processing_cost(file_size_gb, data_type)
        
        if estimated_cost > max_cost:
            logging.warning(
                f"File {file_key} estimated cost ${estimated_cost:.4f} exceeds threshold ${max_cost}"
            )
            return False
        
        return True
    
    @staticmethod
    def estimate_batch_cost(file_sizes: Dict[str, int], data_types: Dict[str, str]) -> float:
        """Estimate total cost for processing a batch of files"""
        total_cost = 0.0
        
        for file_key, file_size in file_sizes.items():
            data_type = data_types.get(file_key, 'image')
            file_size_gb = file_size / (1024 ** 3)
            total_cost += CostOptimizer.estimate_processing_cost(file_size_gb, data_type)
        
        return total_cost
    
    @staticmethod
    def get_cost_saving_recommendations(processing_stats: Dict) -> Dict[str, str]:
        """Generate cost saving recommendations based on processing patterns"""
        recommendations = []
        
        total_files = processing_stats.get('total_processed', 0)
        failed_files = processing_stats.get('failed', 0)
        video_files = processing_stats.get('video_processed', 0)
        
        # Recommendation based on failure rate
        if failed_files > 0 and (failed_files / total_files) > 0.1:
            recommendations.append(
                "High failure rate detected. Consider implementing better file validation "
                "to reduce processing costs on invalid files."
            )
        
        # Recommendation for video processing
        if video_files > 0:
            recommendations.append(
                "Video processing is expensive. Consider using Spot Instances or "
                "reserving instances for cost savings."
            )
        
        # Recommendation for file sizes
        if processing_stats.get('average_file_size_mb', 0) > 100:
            recommendations.append(
                "Large files detected. Consider compressing files before processing "
                "or implementing chunked processing."
            )
        
        return {
            'total_estimated_cost': processing_stats.get('estimated_cost', 0),
            'recommendations': recommendations
        }
