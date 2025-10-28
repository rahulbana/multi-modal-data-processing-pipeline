import cv2
import numpy as np
from PIL import Image
import io
from typing import Optional, Tuple
from .logger import PipelineLogger

class ImageProcessor:
    """Handles image preprocessing for ML/DL classification"""
    
    def __init__(self, logger: PipelineLogger, config: dict):
        self.logger = logger
        self.config = config
        self.processing_config = config['image_processing']
    
    def process_image(self, image_data: bytes, original_key: str) -> Optional[bytes]:
        """Apply preprocessing pipeline to image"""
        try:
            # Convert bytes to numpy array
            image = self._bytes_to_image(image_data)
            if image is None:
                return None
            
            # Apply transformations
            image = self._resize_image(image)
            image = self._normalize_image(image)
            image = self._convert_color_space(image)
            
            # Convert back to bytes
            return self._image_to_bytes(image, original_key)
            
        except Exception as e:
            self.logger.error(f"Image processing failed for {original_key}: {str(e)}")
            return None
    
    def _bytes_to_image(self, image_data: bytes) -> Optional[np.ndarray]:
        """Convert bytes to OpenCV image"""
        try:
            np_array = np.frombuffer(image_data, np.uint8)
            image = cv2.imdecode(np_array, cv2.IMREAD_COLOR)
            
            if image is None:
                raise ValueError("Failed to decode image")
                
            return image
        except Exception as e:
            self.logger.error(f"Image decoding failed: {str(e)}")
            return None
    
    def _resize_image(self, image: np.ndarray) -> np.ndarray:
        """Resize image to target dimensions"""
        target_size = self.processing_config['target_size']
        return cv2.resize(image, tuple(target_size), interpolation=cv2.INTER_AREA)
    
    def _normalize_image(self, image: np.ndarray) -> np.ndarray:
        """Normalize image pixel values"""
        if self.processing_config['normalization']:
            # Convert to float and normalize to [0, 1]
            image = image.astype(np.float32) / 255.0
        return image
    
    def _convert_color_space(self, image: np.ndarray) -> np.ndarray:
        """Convert color space if needed"""
        color_mode = self.processing_config['color_mode']
        if color_mode.upper() == 'RGB':
            image = cv2.cvtColor(image, cv2.COLOR_BGR2RGB)
        return image
    
    def _image_to_bytes(self, image: np.ndarray, original_key: str) -> Optional[bytes]:
        """Convert processed image back to bytes"""
        try:
            # Handle different formats based on normalization
            if image.dtype == np.float32:
                image = (image * 255).astype(np.uint8)
            
            # Determine output format
            if original_key.lower().endswith('.png'):
                success, encoded_image = cv2.imencode('.png', image)
            else:
                success, encoded_image = cv2.imencode('.jpg', image, [cv2.IMWRITE_JPEG_QUALITY, 95])
            
            if success:
                return encoded_image.tobytes()
            else:
                raise ValueError("Failed to encode image")
                
        except Exception as e:
            self.logger.error(f"Image encoding failed: {str(e)}")
            return None
    
    def validate_image(self, image_data: bytes) -> bool:
        """Validate image integrity"""
        try:
            image = self._bytes_to_image(image_data)
            return image is not None and image.size > 0
        except:
            return False
