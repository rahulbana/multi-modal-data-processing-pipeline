# Multi-Modal Data Processing Pipeline

A production-ready, scalable data processing pipeline for machine learning and deep learning workflows. This pipeline handles image, audio, and video data with comprehensive preprocessing, monitoring, and cost optimization.

## Overview
This pipeline automates the processing of multi-modal data for ML/DL tasks, featuring:

- **Multi-format Support**: Images (JPEG, PNG, BMP), Audio (WAV, MP3, FLAC, M4A, AAC), Video (MP4, AVI, MOV, MKV, FLV, WebM)
- **Production Ready**: Comprehensive error handling, monitoring, and resource management
- **Cost Optimized**: Per-file cost estimation and budget controls
- **Security Focused**: File validation, sanitization, and encryption checks
- **Cloud Native**: Designed for AWS EC2, S3, and CloudWatch

## Architecture

![Screenshot of a comment on a GitHub issue showing an image, added in the Markdown, of an Octocat smiling and raising a tentacle.](https://myoctocat.com/assets/images/base-octocat.svg)
![alt text](assets/architecture_diagram.png)

## Project Structure

```
data_processing_pipeline/
├── assets/
│   └── architecture_diagram.png      # Architecture Diagram
├── config/
│   └── pipeline_config.yaml          # Main configuration
├── src/
│   ├── pipeline.py                   # Main pipeline orchestrator
│   ├── image_processor.py            # Image processing logic
│   ├── audio_processor.py            # Audio processing logic
│   ├── video_processor.py            # Video processing logic
│   ├── s3_manager.py                 # S3 operations handler
│   ├── logger.py                     # Enhanced logging
│   ├── resource_monitor.py           # Resource monitoring
│   ├── config_validator.py           # Configuration validation
│   ├── error_handler.py              # Error handling & recovery
│   ├── performance_optimizer.py      # Performance optimization
│   ├── cloudwatch_metrics.py         # CloudWatch integration
│   ├── cost_optimizer.py             # Cost optimization
│   ├── security_manager.py           # Security validation
│   └── ffmpeg_manager.py             # FFmpeg management
├── dags/
│   └── data_processing_dag.py        # Airflow DAG
├── scripts/
│   ├── setup_environment.sh          # Environment setup
│   ├── install_ffmpeg.sh             # FFmpeg installation
│   └── preflight_check.py            # Pre-flight validation
├── monitoring/
│   └── cloudwatch_alarms.yaml        # CloudWatch alarms
├── requirements.txt
├── run_pipeline.py
└── README.md
```

# Quick Start

## Prerequisites
- Python 3.8+
- AWS Account with S3, EC2, CloudWatch access
- Apache Airflow (for orchestration)
- FFmpeg (for audio/video processing)

## Environment Setup

1. Run the environment setup script:
```bash
git clone <repository-url>
cd data_processing_pipeline

chmod +x scripts/setup_environment.sh
./scripts/setup_environment.sh

source /home/ec2-user/data_pipeline_env/bin/activate
```

## Configuration

Edit config/pipeline_config.yaml

Install FFmpeg (required for media processing):
```bash
./scripts/install_ffmpeg.sh
./scripts/setup_ffmpeg.sh
```

3If using EC2, configure the instance:
```bash
./scripts/ec2_setup.sh
```

Install the required Python dependencies:
```bash
pip install -r requirements.txt
```

Run preflight checks:
```bash
python scripts/preflight_check.py
```

## Usage

To run the pipeline:

```bash
python run_pipeline.py
```

# AWS Setup

## Create S3 Buckets:

```bash
aws s3 mb s3://raw-data-bucket
aws s3 mb s3://processed-data-bucket  
aws s3 mb s3://pipeline-logs-bucket
```

## Configure IAM Role for EC2 instance with permissions for:

- S3 full access to specified buckets
- CloudWatch metrics and logs
- EC2 instance metadata

## Set Up Airflow (if using orchestration):

### Copy DAG to Airflow directory
- cp dags/data_processing_dag.py $AIRFLOW_HOME/dags/

### Configure AWS connection in Airflow
- airflow connections add aws_default \
  --conn-type aws \
  --conn-login <ACCESS_KEY> \
  --conn-password <SECRET_KEY> \
  --conn-extra '{"region_name": "us-east-1"}'

For Airflow integration, ensure the DAG file is properly placed in your Airflow DAGs directory.

## Components

### Core Processing
- **Audio Processor**: Handles audio processing operations (`src/audio_processor.py`)
- **Image Processor**: Handles image processing operations (`src/image_processor.py`)
- **Video Processor**: Handles video processing operations (`src/video_processor.py`)
- **FFmpeg Manager**: Manages FFmpeg operations for media processing (`src/ffmpeg_manager.py`)

### Infrastructure & Storage
- **S3 Manager**: Manages S3 bucket operations for media storage (`src/s3_manager.py`)
- **Security Manager**: Handles access control and security (`src/security_manager.py`)

### Optimization & Performance
- **Cost Optimizer**: Optimizes resource usage and costs (`src/cost_optimizer.py`)
- **Performance Optimizer**: Manages performance optimization (`src/performance_optimizer.py`)
- **Video Processing Optimizer**: Specific optimizations for video processing (`src/video_processing_optimizer.py`)
- **Resource Monitor**: Monitors system resource usage (`src/resource_monitor.py`)

### Monitoring & Error Handling
- **CloudWatch Metrics**: AWS CloudWatch integration (`src/cloudwatch_metrics.py`)
- **Error Handler**: Generic error handling (`src/error_handler.py`)
- **Pipeline Error Handler**: Pipeline-specific error handling (`src/pipeline_error_handler.py`)
- **Logger**: Provides logging functionality (`src/logger.py`)

### Configuration & Pipeline
- **Config Validator**: Validates pipeline configuration (`src/config_validator.py`)
- **Pipeline**: Orchestrates the processing workflow (`src/pipeline.py`)

## Configuration

The pipeline can be configured through `config/pipeline_config.yaml`. Update the configuration file to customize:

- Media Processing Settings
  - Audio processing parameters
  - Image processing parameters
  - Video processing parameters
  - FFmpeg configuration
- Infrastructure
  - S3 bucket settings
  - EC2 instance configurations
  - Security and access control
- Performance & Optimization
  - Resource allocation
  - Cost optimization settings
  - Performance tuning parameters
- Monitoring & Logging
  - CloudWatch metrics and alarms
  - Logging preferences
  - Error handling configuration
- Pipeline Settings
  - Workflow options
  - Processing queue settings
  - Scaling parameters

## Airflow DAG

The project includes an Airflow DAG (`dags/data_processing_dag.py`) that automates the media processing workflow for images, audio, and video files. The DAG can be scheduled and monitored through the Airflow web interface.

## Requirements

### System Requirements
- FFmpeg installed and configured (handled by setup scripts)
- Sufficient storage space for media processing
- AWS credentials configured for S3 and CloudWatch access

### Python Dependencies
See `requirements.txt` for a complete list of Python dependencies.

### AWS Services
- S3 for media storage
- CloudWatch for monitoring and alarms
- EC2 for processing (optional)

### Monitoring
CloudWatch alarms are configured in `monitoring/cloudwatch_alarms.yaml` for:
- Resource utilization
- Processing performance
- Error rates
- Cost thresholds


## Usage Examples

#### Standalone Execution

```bash
python run_pipeline.py
python run_pipeline.py --data-types video
python run_pipeline.py --prefix "user-uploads/" --data-types image audio
python run_pipeline.py --skip-preflight
```

#### Airflow Orchestration

```bash
airflow dags trigger data_processing_pipeline
airflow dags trigger data_processing_pipeline \
  --conf '{"data_types": ["image", "video"], "prefix": "daily-batch/"}'
airflow dags trigger pipeline_maintenance
```

### Processing Output Structure

processed-data-bucket/
├── images/processed/
│   └── image1.jpg
├── audio/processed/
│   └── audio1.wav
├── videos/processed/
│   └── video1.mp4
├── frames/
│   └── video1/
│       ├── frame_000001.jpg
│       ├── frame_000002.jpg
│       └── ...
├── audio/
│   └── video1.wav
└── metadata/
    └── video1.json

### 🔧 Processing Features

#### Image Processing

- **Resizing**: Standardized dimensions (224x224 default)
- **Normalization**: Pixel values scaled to [0,1]
- **Color Conversion**: BGR to RGB for DL frameworks
- **Format Preservation**: JPEG/PNG with quality compression


#### Audio Processing

- **Resampling**: Standardized sample rate (22.05kHz)
- **Duration Normalization**: Trim/pad to target length
- **Noise Reduction**: Silence removal and noise reduction
- **Normalization**: Audio level normalization
- **Feature Extraction**: Optional MFCC features


#### Video Processing

- **Frame Extraction**: Configurable sampling rate
- **Audio Extraction**: Separate audio tracks
- **Resolution Standardization**: Target resolution and FPS
- **Duration Control**: Trim to target length
- **Metadata Extraction**: Comprehensive video metadata


## 📊 Monitoring & Logging

### CloudWatch Metrics

The pipeline sends metrics to CloudWatch for monitoring:

- **FilesProcessed**: Total files processed per data type
- **SuccessRate**: Processing success rate percentage
- **ProcessingTime**: Execution time in seconds
- **MemoryUsage**: System memory utilization
- **ErrorCount**: Breakdown of error types


### Logging

/var/log/data_pipeline/
├── pipeline_20240115.log
├── pipeline_20240116.log
└── ...


#### Log format:

```
{
  "timestamp": "2024-01-15T10:30:00",
  "level": "INFO",
  "component": "pipeline",
  "message": "Batch processing completed",
  "data": {
    "batch_size": 50,
    "success_rate": 95.2,
    "processing_time": 125.5
  }
}
```


## Alerts & Notifications

#### CloudWatch alarms monitor:

- Success rate below 90%
- High error counts
- Resource utilization thresholds
- Processing rate anomalies


### Optimization Features

- **File Size Limits**: Skip oversized files
- **Cost Thresholds**: Per-file budget controls
- **Batch Optimization**: Memory-aware batch sizing
- **Resource Monitoring**: Prevent overutilization

### Cost Saving Recommendations

The pipeline provides recommendations based on processing patterns:

- Use Spot Instances for non-critical processing
- Implement file compression for large files
- Reserve instances for consistent workloads
- Optimize batch sizes for resource efficiency


###  🔒 Security Features

#### Validation & Sanitization

- File Type Validation: Whitelisted extensions only
- Path Traversal Prevention: Sanitized filenames
- Malicious Pattern Detection: Basic content scanning
- Size Limits: Maximum file size enforcement


#### AWS Security

- S3 Encryption: Bucket encryption validation
- IAM Roles: Least privilege access
- Temporary Credentials: Secure credential management


## 🚨 Error Handling & Recovery

### Comprehensive Error Management

- **MemoryError**: Skip file, cannot recover
- **IOError**: Retry with exponential backoff  
- **ValueError**: Skip invalid file
- **TimeoutError**: Retry with longer timeout


#### Retry Mechanisms

- **Configurable Retries**: 3 attempts by default
- **Exponential Backoff**: Increasing delay between retries
- **Graceful Degradation**: Continue processing other files on failures


## Error Reporting

Detailed error reports include:

- Error type and frequency
- File context and timestamps
- Recovery attempts and outcomes
- System resource state during errors

## 📈 Performance Optimization

#### Resource Management

- **Memory Monitoring**: Real-time memory usage tracking
- **Dynamic Batching**: Resource-aware batch sizing
- **Parallel Processing**: Configurable worker threads
- **CPU Optimization**: OpenCV and FFmpeg optimizations

### Performance Features

- **OpenCV Optimization**: Multi-threading and optimized code paths
- **FFmpeg Optimization**: Performance presets and multi-threading
- **Memory Limits**: Process-level memory constraints
- **Disk Space Monitoring**: Prevent storage exhaustion


### Benchmarking

Typical processing speeds on c5.xlarge instance:

- **Images**: 100+ files/minute
- **Audio**: 50+ files/minute
- **Video**: 10+ files/minute (depending on duration)


## 🛠️ Maintenance & Operations

### Daily Operations

```bash
python scripts/preflight_check.py

python run_pipeline.py --upload-logs

aws cloudwatch get-metric-statistics \
  --namespace DataProcessingPipeline \
  --metric-name SuccessRate \
  --start-time 2024-01-15T00:00:00Z \
  --end-time 2024-01-15T23:59:59Z
```

## Weekly Maintenance

```bash
airflow dags trigger pipeline_maintenance

python -c "
from src.cost_optimizer import CostOptimizer
print(CostOptimizer.get_cost_saving_recommendations(stats))
"
```

## Troubleshooting Common Issues

### FFmpeg Not Found

```bash
./scripts/install_ffmpeg.sh
```

### Insufficient Memory

```bash
# Increase swap space
sudo dd if=/dev/zero of=/swapfile2 bs=128M count=8
sudo chmod 600 /swapfile2
sudo mkswap /swapfile2
sudo swapon /swapfile2
```

### S3 Access Denied

```bash
aws s3 ls s3://your-bucket/
```


### High Error Rates

- Check file formats and sizes
- Review CloudWatch error metrics
- Verify resource utilization



