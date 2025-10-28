import jsonschema
from typing import Dict, Any, List, Tuple
import yaml
import os
import psutil

class ConfigValidator:
    """Validate pipeline configuration against schema with detailed error reporting"""
    
    CONFIG_SCHEMA = {
        "type": "object",
        "required": ["aws", "image_processing", "audio_processing", "video_processing", "pipeline", "logging"],
        "properties": {
            "aws": {
                "type": "object",
                "required": ["region", "source_bucket", "destination_bucket", "log_bucket"],
                "properties": {
                    "region": {"type": "string", "minLength": 1},
                    "source_bucket": {"type": "string", "minLength": 1},
                    "destination_bucket": {"type": "string", "minLength": 1},
                    "log_bucket": {"type": "string", "minLength": 1}
                }
            },
            "image_processing": {
                "type": "object",
                "required": ["target_size", "supported_formats"],
                "properties": {
                    "target_size": {
                        "type": "array",
                        "items": {"type": "number", "minimum": 1},
                        "minItems": 2,
                        "maxItems": 2
                    },
                    "normalization": {"type": "boolean"},
                    "color_mode": {"type": "string", "enum": ["RGB", "BGR", "GRAY"]},
                    "supported_formats": {
                        "type": "array",
                        "items": {"type": "string", "pattern": "^\\.[a-zA-Z0-9]+$"},
                        "minItems": 1
                    }
                }
            },
            "audio_processing": {
                "type": "object",
                "required": ["target_sr", "supported_formats"],
                "properties": {
                    "target_sr": {"type": "number", "minimum": 8000, "maximum": 48000},
                    "duration": {"type": "number", "minimum": 0.1},
                    "normalize": {"type": "boolean"},
                    "remove_silence": {"type": "boolean"},
                    "supported_formats": {
                        "type": "array",
                        "items": {"type": "string", "pattern": "^\\.[a-zA-Z0-9]+$"},
                        "minItems": 1
                    }
                }
            },
            "video_processing": {
                "type": "object",
                "required": ["target_resolution", "target_fps", "supported_formats"],
                "properties": {
                    "target_resolution": {
                        "type": "array",
                        "items": {"type": "number", "minimum": 1},
                        "minItems": 2,
                        "maxItems": 2
                    },
                    "target_fps": {"type": "number", "minimum": 1, "maximum": 120},
                    "duration": {"type": "number", "minimum": 0.1},
                    "max_duration": {"type": "number", "minimum": 1},
                    "supported_formats": {
                        "type": "array",
                        "items": {"type": "string", "pattern": "^\\.[a-zA-Z0-9]+$"},
                        "minItems": 1
                    }
                }
            },
            "pipeline": {
                "type": "object",
                "required": ["batch_size", "max_workers", "data_types"],
                "properties": {
                    "batch_size": {"type": "number", "minimum": 1, "maximum": 1000},
                    "max_workers": {"type": "number", "minimum": 1, "maximum": 50},
                    "retry_attempts": {"type": "number", "minimum": 0, "maximum": 10},
                    "retry_delay": {"type": "number", "minimum": 0},
                    "data_types": {
                        "type": "array",
                        "items": {"type": "string", "enum": ["image", "audio", "video"]},
                        "minItems": 1
                    },
                    "memory_threshold_gb": {"type": "number", "minimum": 0.1},
                    "max_file_size_gb": {"type": "number", "minimum": 0.001}
                }
            },
            "logging": {
                "type": "object",
                "required": ["level", "local_log_path"],
                "properties": {
                    "level": {"type": "string", "enum": ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]},
                    "format": {"type": "string"},
                    "local_log_path": {"type": "string"},
                    "structured_logging": {"type": "boolean"}
                }
            }
        }
    }
    
    @classmethod
    def validate_config(cls, config: Dict[str, Any]) -> Tuple[bool, List[str]]:
        """Validate configuration against schema and return results with error messages"""
        errors = []
        
        try:
            # Validate against JSON schema
            jsonschema.validate(instance=config, schema=cls.CONFIG_SCHEMA)
        except jsonschema.ValidationError as e:
            errors.append(f"Schema validation failed: {e.message}")
        
        # Additional custom validations
        errors.extend(cls._validate_cross_dependencies(config))
        errors.extend(cls._validate_file_paths(config))
        errors.extend(cls._validate_resource_limits(config))
        
        return len(errors) == 0, errors
    
    @classmethod
    def _validate_cross_dependencies(cls, config: Dict[str, Any]) -> List[str]:
        """Validate cross-dependent configuration values"""
        errors = []
        
        # Check if batch size is reasonable for available data types
        batch_size = config['pipeline']['batch_size']
        max_workers = config['pipeline']['max_workers']
        
        if 'video' in config['pipeline']['data_types'] and batch_size > 50:
            errors.append("Batch size should be <= 50 when processing video files")
        
        if batch_size < max_workers:
            errors.append("Batch size should be >= max_workers for optimal performance")
        
        return errors
    
    @classmethod
    def _validate_file_paths(cls, config: Dict[str, Any]) -> List[str]:
        """Validate file paths and directories"""
        errors = []
        
        log_path = config['logging']['local_log_path']
        if not os.path.exists(log_path):
            try:
                os.makedirs(log_path, exist_ok=True)
            except OSError as e:
                errors.append(f"Cannot create log directory {log_path}: {e}")
        
        return errors
    
    @classmethod
    def _validate_resource_limits(cls, config: Dict[str, Any]) -> List[str]:
        """Validate resource limits and thresholds"""
        errors = []
        
        memory_threshold = config['pipeline'].get('memory_threshold_gb', 8.0)
        available_memory = psutil.virtual_memory().available / (1024 ** 3)
        
        if memory_threshold > available_memory:
            errors.append(f"Memory threshold ({memory_threshold}GB) exceeds available memory ({available_memory:.1f}GB)")
        
        return errors
    
    @classmethod
    def validate_and_load_config(cls, config_path: str) -> Tuple[Dict[str, Any], List[str]]:
        """Load and validate configuration from file"""
        try:
            with open(config_path, 'r') as file:
                config = yaml.safe_load(file)
            
            is_valid, errors = cls.validate_config(config)
            
            if not is_valid:
                return None, errors
            
            return config, []
            
        except Exception as e:
            return None, [f"Failed to load configuration: {str(e)}"]
