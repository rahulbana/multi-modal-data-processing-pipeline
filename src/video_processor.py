import cv2
import numpy as np
import os
import tempfile
from typing import Optional, List, Tuple, Dict
import subprocess
import json
from .logger import StructuredLogger
from .ffmpeg_manager import FFmpegManager
from .resource_monitor import ResourceMonitor

class VideoProcessor:
    """Handles video preprocessing for ML/DL tasks including frame extraction and video transformation"""
    
    def __init__(self, logger: StructuredLogger, config: dict):
        self.logger = logger
        self.config = config
        self.video_config = config['video_processing']
        self.resource_monitor = ResourceMonitor()
        
        # Check FFmpeg availability
        if not FFmpegManager.check_ffmpeg_available():
            self.logger.warning("FFmpeg is not available. Audio extraction will fail.")
    
    def process_video(self, video_data: bytes, original_key: str) -> Optional[Dict]:
        """Apply preprocessing pipeline to video file with resource monitoring"""
        # Check memory before processing
        if not self.resource_monitor.check_memory_usage():
            self.logger.error(f"Insufficient memory for video processing: {original_key}")
            return None
        
        try:
            # Set memory limit for video processing
            self.resource_monitor.set_memory_limit(4.0)  # 4GB limit
            
            # Save video data to temporary file for processing
            with tempfile.NamedTemporaryFile(delete=False, suffix=os.path.splitext(original_key)[1]) as temp_file:
                temp_file.write(video_data)
                temp_file.flush()
                temp_path = temp_file.name
            
            processed_data = {}
            
            # Check video duration before processing
            if not self._should_process_video(temp_path):
                self.logger.warning(f"Video too long, skipping: {original_key}")
                os.unlink(temp_path)
                return None
            
            # Process video based on configuration
            if self.video_config['extract_frames']:
                frames = self._extract_frames(temp_path, original_key)
                if frames:
                    processed_data['frames'] = frames
            
            if self.video_config['extract_audio'] and FFmpegManager.check_ffmpeg_available():
                audio = self._extract_audio(temp_path, original_key)
                if audio:
                    processed_data['audio'] = audio
            
            # Process full video (resize, adjust fps, trim)
            processed_video = self._process_video_file(temp_path, original_key)
            if processed_video:
                processed_data['video'] = processed_video
            
            # Get video metadata
            metadata = self._get_video_metadata(temp_path)
            if metadata:
                processed_data['metadata'] = metadata
            
            # Clean up temporary file
            os.unlink(temp_path)
            
            return processed_data if processed_data else None
            
        except MemoryError:
            self.logger.error(f"Memory limit exceeded for video: {original_key}")
            return None
        except Exception as e:
            self.logger.error(f"Video processing failed for {original_key}: {str(e)}")
            # Clean up temporary file in case of error
            try:
                if 'temp_path' in locals():
                    os.unlink(temp_path)
            except:
                pass
            return None
    
    def _should_process_video(self, video_path: str) -> bool:
        """Check if video should be processed based on duration"""
        cap = cv2.VideoCapture(video_path)
        fps = cap.get(cv2.CAP_PROP_FPS)
        frame_count = cap.get(cv2.CAP_PROP_FRAME_COUNT)
        duration = frame_count / fps if fps > 0 else 0
        cap.release()
        
        max_duration = self.video_config.get('max_duration', 300)  # 5 minutes default
        return duration <= max_duration
    
    # ... rest of the video processor methods remain similar but use FFmpegManager for audio extraction
    def _extract_audio(self, video_path: str, original_key: str) -> Optional[bytes]:
        """Extract audio track from video file using FFmpeg"""
        try:
            # Use ffmpeg to extract audio
            with tempfile.NamedTemporaryFile(delete=False, suffix='.wav') as audio_file:
                audio_path = audio_file.name
            
            # Build FFmpeg command
            cmd = FFmpegManager.get_ffmpeg_command()
            cmd.extend([
                '-i', video_path, 
                '-vn', '-acodec', 'pcm_s16le',
                '-ar', str(self.video_config.get('audio_sample_rate', 22050)),
                '-ac', '1',  # mono
                audio_path
            ])
            
            result = subprocess.run(cmd, capture_output=True, text=True)
            
            if result.returncode != 0:
                raise Exception(f"FFmpeg failed: {result.stderr}")
            
            # Read extracted audio
            with open(audio_path, 'rb') as f:
                audio_data = f.read()
            
            # Clean up temporary audio file
            os.unlink(audio_path)
            
            self.logger.info(f"Successfully extracted audio from {original_key}")
            return audio_data
            
        except Exception as e:
            self.logger.error(f"Audio extraction failed for {original_key}: {str(e)}")
            # Clean up temporary file
            try:
                if 'audio_path' in locals():
                    os.unlink(audio_path)
            except:
                pass
            return None
    
    # ... other methods remain the same
    def _extract_frames(self, video_path: str, original_key: str) -> Optional[List[np.ndarray]]:
        """Extract frames from video file at specified intervals"""
        try:
            cap = cv2.VideoCapture(video_path)
            fps = cap.get(cv2.CAP_PROP_FPS)
            frame_interval = int(fps * self.video_config.get('frame_extraction_interval', 1))  # default every second
            
            frames = []
            frame_count = 0
            
            while True:
                ret, frame = cap.read()
                if not ret:
                    break
                
                if frame_count % frame_interval == 0:
                    frames.append(frame)
                
                frame_count += 1
            
            cap.release()
            self.logger.info(f"Successfully extracted {len(frames)} frames from {original_key}")
            return frames
            
        except Exception as e:
            self.logger.error(f"Frame extraction failed for {original_key}: {str(e)}")
            return None

    def _process_video_file(self, video_path: str, original_key: str) -> Optional[bytes]:
        """Process full video file (resize, adjust fps, trim) and return processed video data"""
        try:
            cap = cv2.VideoCapture(video_path)
            fps = cap.get(cv2.CAP_PROP_FPS)
            width = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH))
            height = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT))
            
            target_width = self.video_config.get('target_width', width)
            target_height = self.video_config.get('target_height', height)
            target_fps = self.video_config.get('target_fps', fps)
            max_duration = self.video_config.get('max_duration', 300)  # 5 minutes default
            
            fourcc = cv2.VideoWriter_fourcc(*'mp4v')
            with tempfile.NamedTemporaryFile(delete=False, suffix='.mp4') as temp_output:
                output_path = temp_output.name
            
            out = cv2.VideoWriter(output_path, fourcc, target_fps, (target_width, target_height))
            
            frame_count = 0
            max_frames = int(target_fps * max_duration)
            
            while True:
                ret, frame = cap.read()
                if not ret or frame_count >= max_frames:
                    break
                
                # Resize frame
                resized_frame = cv2.resize(frame, (target_width, target_height))
                out.write(resized_frame)
                
                frame_count += 1
            
            cap.release()
            out.release()
            
            # Read processed video data
            with open(output_path, 'rb') as f:
                video_data = f.read()
            
            # Clean up temporary output file
            os.unlink(output_path)
            
            self.logger.info(f"Successfully processed video: {original_key}")
            return video_data
            
        except Exception as e:
            self.logger.error(f"Video processing failed for {original_key}: {str(e)}")
            # Clean up temporary file
            try:
                if 'output_path' in locals():
                    os.unlink(output_path)
            except:
                pass
            return None

    def _get_video_metadata(self, video_path: str) -> Optional[Dict]:
        """Retrieve metadata from video file using FFmpeg"""
        try:
            cmd = FFmpegManager.get_ffmpeg_command()
            cmd.extend(['-i', video_path, '-hide_banner'])
            
            result = subprocess.run(cmd, capture_output=True, text=True)
            
            if result.returncode != 0:
                raise Exception(f"FFmpeg failed: {result.stderr}")
            
            # Parse metadata from stderr
            metadata = {}
            for line in result.stderr.split('\n'):
                if 'Duration' in line:
                    metadata['duration'] = line.split('Duration:')[1].split(',')[0].strip()
                if 'Stream' in line and 'Video' in line:
                    metadata['video_stream'] = line.strip()
                if 'Stream' in line and 'Audio' in line:
                    metadata['audio_stream'] = line.strip()
            
            self.logger.info(f"Successfully retrieved metadata for video")
            return metadata
            
        except Exception as e:
            self.logger.error(f"Metadata extraction failed: {str(e)}")
            return None
