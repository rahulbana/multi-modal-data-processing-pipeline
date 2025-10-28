#!/usr/bin/env python3
"""
Enhanced standalone script to run the data processing pipeline with pre-flight checks
"""

import argparse
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'src'))

from pipeline import DataProcessingPipeline
from scripts.preflight_check import main as preflight_check

def main():
    parser = argparse.ArgumentParser(description='Enhanced Data Processing Pipeline')
    parser.add_argument('--data-types', nargs='+', choices=['image', 'audio', 'video'], 
                       help='Data types to process (default: all)')
    parser.add_argument('--prefix', type=str, help='S3 prefix to filter files')
    parser.add_argument('--upload-logs', action='store_true', help='Upload logs to S3')
    parser.add_argument('--skip-preflight', action='store_true', 
                       help='Skip pre-flight checks (not recommended)')
    parser.add_argument('--config', type=str, default='config/pipeline_config.yaml',
                       help='Path to configuration file')
    
    args = parser.parse_args()
    
    # Run pre-flight checks unless skipped
    if not args.skip_preflight:
        print("Running pre-flight checks...")
        if not preflight_check():
            print("Pre-flight checks failed. Use --skip-preflight to bypass (not recommended).")
            sys.exit(1)
        print("Pre-flight checks passed! Starting pipeline...\n")
    
    pipeline = DataProcessingPipeline(args.config)
    
    if args.upload_logs:
        print("Uploading logs to S3...")
        pipeline.upload_daily_logs()
        print("Log upload completed!")
    else:
        print("Starting enhanced data processing pipeline...")
        stats = pipeline.run(args.data_types, args.prefix)
        
        print("\n" + "="*60)
        print("🏁 PIPELINE EXECUTION COMPLETED")
        print("="*60)
        print(f"📊 Summary:")
        print(f"   Total processed: {stats['total_processed']}")
        print(f"   Successful: {stats['successful']}")
        print(f"   Failed: {stats['failed']}")
        print(f"   Success rate: {stats.get('success_rate', 0):.1f}%")
        print(f"   Processing time: {stats.get('processing_time', 0):.1f} seconds")
        print(f"   Estimated cost: ${stats.get('estimated_cost', 0):.4f}")
        print("\n📁 Breakdown:")
        print(f"   Images: {stats.get('image_processed', 0)}")
        print(f"   Audio: {stats.get('audio_processed', 0)}")
        print(f"   Video: {stats.get('video_processed', 0)}")
        print("="*60)

if __name__ == "__main__":
    main()
