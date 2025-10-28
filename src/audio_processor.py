import librosa
import numpy as np
import soundfile as sf
import io
from typing import Optional, Tuple
import noisereduce as nr
from pydub import AudioSegment
import tempfile
import os
from .logger import PipelineLogger

class AudioProcessor:
    """Handles audio preprocessing for ML/DL classification tasks"""
    
    def __init__(self, logger: PipelineLogger, config: dict):
        self.logger = logger
        self.config = config
        self.audio_config = config['audio_processing']
    
    def process_audio(self, audio_data: bytes, original_key: str) -> Optional[bytes]:
        """Apply preprocessing pipeline to audio file"""
        try:
            # Convert bytes to audio array
            audio_array, original_sr = self._bytes_to_audio(audio_data, original_key)
            if audio_array is None:
                return None
            
            # Apply transformations
            audio_array = self._resample_audio(audio_array, original_sr)
            audio_array = self._trim_or_pad_audio(audio_array)
            audio_array = self._normalize_audio(audio_array)
            audio_array = self._remove_silence(audio_array)
            
            # Convert back to bytes
            return self._audio_to_bytes(audio_array, original_key)
            
        except Exception as e:
            self.logger.error(f"Audio processing failed for {original_key}: {str(e)}")
            return None
    
    def _bytes_to_audio(self, audio_data: bytes, original_key: str) -> Optional[Tuple[np.ndarray, int]]:
        """Convert bytes to audio array using appropriate method based on format"""
        try:
            # For MP3, M4A, AAC - use pydub first
            if original_key.lower().endswith(('.mp3', '.m4a', '.aac')):
                return self._convert_compressed_audio(audio_data)
            else:
                # For WAV, FLAC - use soundfile directly
                with io.BytesIO(audio_data) as audio_file:
                    audio_array, sample_rate = sf.read(audio_file)
                    # Convert stereo to mono if needed
                    if len(audio_array.shape) > 1:
                        audio_array = np.mean(audio_array, axis=1)
                    return audio_array, sample_rate
                    
        except Exception as e:
            self.logger.error(f"Audio decoding failed for {original_key}: {str(e)}")
            return None
    
    def _convert_compressed_audio(self, audio_data: bytes) -> Optional[Tuple[np.ndarray, int]]:
        """Convert compressed audio formats to numpy array"""
        try:
            # Create temporary file
            with tempfile.NamedTemporaryFile(delete=False, suffix='.mp3') as temp_file:
                temp_file.write(audio_data)
                temp_file.flush()
                
                # Load audio using pydub
                audio = AudioSegment.from_file(temp_file.name)
                
                # Convert to numpy array
                samples = np.array(audio.get_array_of_samples())
                sample_rate = audio.frame_rate
                
                # Clean up temporary file
                os.unlink(temp_file.name)
                
                # Normalize to [-1, 1] range
                if audio.sample_width == 2:
                    samples = samples.astype(np.float32) / 32768.0
                elif audio.sample_width == 4:
                    samples = samples.astype(np.float32) / 2147483648.0
                else:
                    samples = samples.astype(np.float32) / 256.0
                
                # Convert stereo to mono if needed
                if audio.channels > 1:
                    samples = samples.reshape(-1, audio.channels)
                    samples = np.mean(samples, axis=1)
                
                return samples, sample_rate
                
        except Exception as e:
            self.logger.error(f"Compressed audio conversion failed: {str(e)}")
            return None
    
    def _resample_audio(self, audio_array: np.ndarray, original_sr: int) -> np.ndarray:
        """Resample audio to target sample rate"""
        target_sr = self.audio_config['target_sr']
        
        if original_sr != target_sr:
            audio_array = librosa.resample(
                audio_array, 
                orig_sr=original_sr, 
                target_sr=target_sr
            )
            self.logger.info(f"Resampled audio from {original_sr}Hz to {target_sr}Hz")
        
        return audio_array
    
    def _trim_or_pad_audio(self, audio_array: np.ndarray) -> np.ndarray:
        """Trim or pad audio to target duration"""
        target_duration = self.audio_config['duration']
        target_sr = self.audio_config['target_sr']
        target_length = int(target_duration * target_sr)
        
        current_length = len(audio_array)
        
        if current_length > target_length:
            # Trim audio
            audio_array = audio_array[:target_length]
            self.logger.info(f"Trimmed audio from {current_length} to {target_length} samples")
        elif current_length < target_length:
            # Pad audio with zeros
            padding = target_length - current_length
            audio_array = np.pad(audio_array, (0, padding), mode='constant')
            self.logger.info(f"Padded audio from {current_length} to {target_length} samples")
        
        return audio_array
    
    def _normalize_audio(self, audio_array: np.ndarray) -> np.ndarray:
        """Normalize audio levels"""
        if self.audio_config['normalize']:
            max_val = np.max(np.abs(audio_array))
            if max_val > 0:
                audio_array = audio_array / max_val
        return audio_array
    
    def _remove_silence(self, audio_array: np.ndarray) -> np.ndarray:
        """Remove silent segments from audio"""
        if self.audio_config['remove_silence']:
            try:
                # Use noisereduce for effective silence removal
                audio_array = nr.reduce_noise(
                    y=audio_array, 
                    sr=self.audio_config['target_sr'],
                    prop_decrease=0.95
                )
                self.logger.info("Applied noise reduction and silence removal")
            except Exception as e:
                self.logger.warning(f"Silence removal failed: {str(e)}")
        
        return audio_array
    
    def _audio_to_bytes(self, audio_array: np.ndarray, original_key: str) -> Optional[bytes]:
        """Convert processed audio array back to bytes"""
        try:
            with io.BytesIO() as audio_buffer:
                # Determine output format based on original file
                if original_key.lower().endswith('.mp3'):
                    format_str = 'MP3'
                elif original_key.lower().endswith('.flac'):
                    format_str = 'FLAC'
                else:
                    format_str = 'WAV'  # Default to WAV
                
                # Write to buffer
                sf.write(
                    audio_buffer, 
                    audio_array, 
                    self.audio_config['target_sr'],
                    format=format_str
                )
                
                return audio_buffer.getvalue()
                
        except Exception as e:
            self.logger.error(f"Audio encoding failed: {str(e)}")
            return None
    
    def validate_audio(self, audio_data: bytes, original_key: str) -> bool:
        """Validate audio file integrity"""
        try:
            audio_array, sr = self._bytes_to_audio(audio_data, original_key)
            return audio_array is not None and len(audio_array) > 0
        except:
            return False
    
    def extract_audio_features(self, audio_data: bytes, original_key: str) -> Optional[dict]:
        """Extract additional audio features for ML (optional)"""
        try:
            audio_array, sr = self._bytes_to_audio(audio_data, original_key)
            if audio_array is None:
                return None
            
            features = {
                'mfcc': librosa.feature.mfcc(
                    y=audio_array, 
                    sr=sr, 
                    n_mfcc=13
                ).mean(axis=1).tolist(),
                'spectral_centroid': librosa.feature.spectral_centroid(
                    y=audio_array, 
                    sr=sr
                ).mean(),
                'zero_crossing_rate': librosa.feature.zero_crossing_rate(audio_array).mean(),
                'duration': len(audio_array) / sr
            }
            
            return features
            
        except Exception as e:
            self.logger.warning(f"Feature extraction failed for {original_key}: {str(e)}")
            return None
