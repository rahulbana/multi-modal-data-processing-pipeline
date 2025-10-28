import boto3
import io
import os
from typing import List, Tuple, Optional, Dict
from botocore.exceptions import ClientError
from .logger import PipelineLogger

class S3Manager:
    """Manages S3 operations for image, audio, and video data"""
    
    def __init__(self, logger: PipelineLogger, config: dict):
        self.logger = logger
        self.config = config
        self.s3_client = boto3.client('s3', region_name=config['aws']['region'])
        self.s3_resource = boto3.resource('s3', region_name=config['aws']['region'])
    
    def list_files(self, data_type: str, prefix: Optional[str] = None) -> List[str]:
        """List all files of specified type in source bucket"""
        try:
            files = []
            paginator = self.s3_client.get_paginator('list_objects_v2')
            
            page_iterator = paginator.paginate(
                Bucket=self.config['aws']['source_bucket'],
                Prefix=prefix or ''
            )
            
            # Get supported formats based on data type
            if data_type == 'image':
                supported_formats = self.config['image_processing']['supported_formats']
            elif data_type == 'audio':
                supported_formats = self.config['audio_processing']['supported_formats']
            elif data_type == 'video':
                supported_formats = self.config['video_processing']['supported_formats']
            else:
                supported_formats = []
            
            for page in page_iterator:
                if 'Contents' in page:
                    for obj in page['Contents']:
                        if any(obj['Key'].lower().endswith(fmt) for fmt in supported_formats):
                            files.append(obj['Key'])
            
            self.logger.info(f"Found {len(files)} {data_type} files in source bucket")
            return files
            
        except ClientError as e:
            self.logger.error(f"Failed to list {data_type} files from S3: {str(e)}")
            raise
    
    def download_file(self, key: str) -> Optional[bytes]:
        """Download file from S3"""
        try:
            response = self.s3_client.get_object(
                Bucket=self.config['aws']['source_bucket'],
                Key=key
            )
            file_data = response['Body'].read()
            self.logger.info(f"Successfully downloaded file: {key}")
            return file_data
            
        except ClientError as e:
            self.logger.error(f"Failed to download file {key}: {str(e)}")
            return None
    
    def upload_processed_file(self, file_data: bytes, key: str, data_type: str) -> bool:
        """Upload processed file to destination bucket"""
        try:
            content_type = self._get_content_type(key, data_type)
            
            self.s3_client.put_object(
                Bucket=self.config['aws']['destination_bucket'],
                Key=key,
                Body=file_data,
                ContentType=content_type
            )
            self.logger.info(f"Successfully uploaded processed {data_type} file: {key}")
            return True
            
        except ClientError as e:
            self.logger.error(f"Failed to upload processed file {key}: {str(e)}")
            return False
    
    def upload_video_artifacts(self, video_key: str, processed_data: Dict) -> bool:
        """Upload all video processing artifacts (frames, audio, metadata)"""
        try:
            base_key = os.path.splitext(video_key)[0]
            success_count = 0
            
            # Upload processed video
            if 'video' in processed_data:
                video_artifact_key = f"videos/processed/{base_key}.mp4"
                if self.upload_processed_file(processed_data['video'], video_artifact_key, 'video'):
                    success_count += 1
            
            # Upload extracted frames
            if 'frames' in processed_data:
                for frame_data, frame_num in processed_data['frames']:
                    frame_key = f"frames/{base_key}/frame_{frame_num:06d}.jpg"
                    if self.upload_processed_file(frame_data, frame_key, 'image'):
                        success_count += 1
            
            # Upload extracted audio
            if 'audio' in processed_data:
                audio_key = f"audio/{base_key}.wav"
                if self.upload_processed_file(processed_data['audio'], audio_key, 'audio'):
                    success_count += 1
            
            # Upload metadata
            if 'metadata' in processed_data:
                import json
                metadata_key = f"metadata/{base_key}.json"
                metadata_json = json.dumps(processed_data['metadata'], default=str)
                if self.upload_processed_file(metadata_json.encode(), metadata_key, 'metadata'):
                    success_count += 1
            
            self.logger.info(f"Uploaded {success_count} video artifacts for {video_key}")
            return success_count > 0
            
        except Exception as e:
            self.logger.error(f"Failed to upload video artifacts for {video_key}: {str(e)}")
            return False
    
    def _get_content_type(self, key: str, data_type: str) -> str:
        """Get appropriate content type for S3 upload"""
        if data_type == 'image':
            if key.lower().endswith('.png'):
                return 'image/png'
            else:
                return 'image/jpeg'
        elif data_type == 'audio':
            if key.lower().endswith('.mp3'):
                return 'audio/mpeg'
            elif key.lower().endswith('.wav'):
                return 'audio/wav'
            elif key.lower().endswith('.flac'):
                return 'audio/flac'
            else:
                return 'audio/mpeg'
        elif data_type == 'video':
            if key.lower().endswith('.mp4'):
                return 'video/mp4'
            elif key.lower().endswith('.avi'):
                return 'video/x-msvideo'
            elif key.lower().endswith('.mov'):
                return 'video/quicktime'
            else:
                return 'video/mp4'
        elif data_type == 'metadata':
            return 'application/json'
        else:
            return 'application/octet-stream'
    
    def check_bucket_access(self) -> Tuple[bool, bool, bool]:
        """Check access to source, destination, and log buckets"""
        source_access = self._check_bucket_access(self.config['aws']['source_bucket'])
        dest_access = self._check_bucket_access(self.config['aws']['destination_bucket'])
        log_access = self._check_bucket_access(self.config['aws']['log_bucket'])
        
        return source_access, dest_access, log_access
    
    def _check_bucket_access(self, bucket_name: str) -> bool:
        """Check if we have access to a specific bucket"""
        try:
            self.s3_client.head_bucket(Bucket=bucket_name)
            return True
        except ClientError:
            return False
    
    def upload_features_metadata(self, features: Dict, key: str, data_type: str) -> bool:
        """Upload extracted features as metadata"""
        try:
            import json
            base_key = os.path.splitext(key)[0]
            features_key = f"features/{data_type}/{base_key}.json"
            
            self.s3_client.put_object(
                Bucket=self.config['aws']['destination_bucket'],
                Key=features_key,
                Body=json.dumps(features, default=str),
                ContentType='application/json'
            )
            self.logger.info(f"Successfully uploaded features metadata: {features_key}")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to upload features metadata: {str(e)}")
            return False
