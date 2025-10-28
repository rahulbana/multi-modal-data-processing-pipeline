import subprocess
import logging
from typing import List, Optional, Tuple

class FFmpegManager:
    """Manage FFmpeg installation, availability, and command execution"""
    
    @staticmethod
    def check_ffmpeg_available() -> bool:
        """Check if FFmpeg is installed and accessible"""
        try:
            result = subprocess.run(
                ['ffmpeg', '-version'], 
                capture_output=True, 
                text=True,
                timeout=10
            )
            return result.returncode == 0
        except (FileNotFoundError, subprocess.TimeoutExpired):
            return False
    
    @staticmethod
    def get_ffmpeg_command() -> List[str]:
        """Get base FFmpeg command with optimized parameters"""
        return [
            'ffmpeg',
            '-loglevel', 'error',  # Reduce verbosity
            '-y',  # Overwrite output files
            '-hide_banner'  # Hide banner information
        ]
    
    @staticmethod
    def execute_ffmpeg_command(command: List[str], timeout: int = 300) -> Tuple[bool, str]:
        """Execute FFmpeg command with timeout and error handling"""
        try:
            result = subprocess.run(
                command,
                capture_output=True,
                text=True,
                timeout=timeout
            )
            
            if result.returncode == 0:
                return True, result.stdout
            else:
                error_msg = result.stderr if result.stderr else "Unknown FFmpeg error"
                return False, error_msg
                
        except subprocess.TimeoutExpired:
            return False, f"FFmpeg command timed out after {timeout} seconds"
        except Exception as e:
            return False, f"Failed to execute FFmpeg command: {str(e)}"
    
    @staticmethod
    def get_ffmpeg_version() -> Optional[str]:
        """Get FFmpeg version information"""
        try:
            result = subprocess.run(
                ['ffmpeg', '-version'],
                capture_output=True,
                text=True
            )
            
            if result.returncode == 0:
                # Extract version from first line
                first_line = result.stdout.split('\n')[0]
                return first_line.strip()
            return None
            
        except Exception as e:
            logging.warning(f"Could not get FFmpeg version: {e}")
            return None
    
    @staticmethod
    def check_codec_support() -> Dict[str, bool]:
        """Check support for common codecs"""
        codecs_to_check = ['libx264', 'aac', 'libmp3lame', 'pcm_s16le']
        support_status = {}
        
        try:
            result = subprocess.run(
                ['ffmpeg', '-codecs'],
                capture_output=True,
                text=True
            )
            
            if result.returncode == 0:
                codecs_output = result.stdout
                for codec in codecs_to_check:
                    support_status[codec] = codec in codecs_output
            else:
                # If we can't check, assume basic support
                for codec in codecs_to_check:
                    support_status[codec] = True
                    
        except Exception as e:
            logging.warning(f"Could not check codec support: {e}")
            # Assume basic support if check fails
            for codec in codecs_to_check:
                support_status[codec] = True
        
        return support_status
