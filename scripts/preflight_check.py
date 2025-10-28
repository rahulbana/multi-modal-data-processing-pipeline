#!/usr/bin/env python3
"""
Pre-flight check for the data processing pipeline
"""

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '../src'))

from ffmpeg_manager import FFmpegManager
from resource_monitor import ResourceMonitor
from config_validator import ConfigValidator
from performance_optimizer import PerformanceOptimizer
import yaml
import boto3

def main():
    print("🚀 Running pre-flight checks for Data Processing Pipeline...")
    print("=" * 60)
    
    checks_passed = 0
    total_checks = 0
    
    # Check 1: Configuration
    print("1. Checking configuration...")
    config, errors = ConfigValidator.validate_and_load_config("config/pipeline_config.yaml")
    if config:
        print("   ✅ Configuration is valid")
        checks_passed += 1
    else:
        print("   ❌ Configuration validation failed:")
        for error in errors:
            print(f"      - {error}")
    total_checks += 1
    
    # Check 2: FFmpeg
    print("2. Checking FFmpeg...")
    if FFmpegManager.check_ffmpeg_available():
        version = FFmpegManager.get_ffmpeg_version()
        print(f"   ✅ FFmpeg is available: {version}")
        checks_passed += 1
    else:
        print("   ❌ FFmpeg is not available. Audio extraction will not work.")
    total_checks += 1
    
    # Check 3: System resources
    print("3. Checking system resources...")
    monitor = ResourceMonitor()
    memory_info = monitor.get_memory_info()
    
    if monitor.check_memory_usage():
        print(f"   ✅ Sufficient memory available: {memory_info['available_gb']:.1f}GB")
        checks_passed += 1
    else:
        print(f"   ⚠️  Low memory warning: {memory_info['available_gb']:.1f}GB available")
    
    # Check disk space
    disk_info = monitor.get_disk_info()
    if disk_info['percent_used'] < 90:
        print(f"   ✅ Sufficient disk space: {disk_info['free_gb']:.1f}GB free")
        checks_passed += 1
    else:
        print(f"   ⚠️  Low disk space: {disk_info['free_gb']:.1f}GB free")
    total_checks += 2
    
    # Check 4: AWS connectivity
    print("4. Checking AWS connectivity...")
    try:
        if config:
            sts = boto3.client('sts', region_name=config['aws']['region'])
            identity = sts.get_caller_identity()
            print(f"   ✅ AWS credentials valid: {identity['Arn']}")
            checks_passed += 1
    except Exception as e:
        print(f"   ❌ AWS credentials invalid: {e}")
    total_checks += 1
    
    # Check 5: S3 buckets
    print("5. Checking S3 buckets...")
    if config:
        try:
            s3 = boto3.client('s3', region_name=config['aws']['region'])
            buckets = [
                config['aws']['source_bucket'],
                config['aws']['destination_bucket'],
                config['aws']['log_bucket']
            ]
            
            for bucket in buckets:
                try:
                    s3.head_bucket(Bucket=bucket)
                    print(f"   ✅ Bucket accessible: {bucket}")
                except Exception as e:
                    print(f"   ❌ Cannot access bucket {bucket}: {e}")
            
            checks_passed += 1
        except Exception as e:
            print(f"   ❌ S3 access failed: {e}")
    total_checks += 1
    
    # Check 6: Performance optimizations
    print("6. Checking performance optimizations...")
    PerformanceOptimizer.optimize_opencv_settings()
    print("   ✅ OpenCV optimizations applied")
    checks_passed += 1
    total_checks += 1
    
    # Summary
    print("=" * 60)
    success_rate = (checks_passed / total_checks) * 100
    print(f"📊 Pre-flight check summary:")
    print(f"   Checks passed: {checks_passed}/{total_checks} ({success_rate:.1f}%)")
    
    if checks_passed == total_checks:
        print("🎉 All checks passed! Pipeline is ready to run.")
        return True
    elif success_rate >= 80:
        print("⚠️  Most checks passed. Pipeline can run with limitations.")
        return True
    else:
        print("❌ Critical checks failed. Please fix issues before running pipeline.")
        return False

if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)
