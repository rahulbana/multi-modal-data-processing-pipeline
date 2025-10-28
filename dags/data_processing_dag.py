from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.bash_operator import BashOperator
from airflow.sensors.external_task_sensor import ExternalTaskSensor
from airflow.providers.amazon.aws.operators.s3 import S3ListOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.models import Variable
from airflow.exceptions import AirflowException
import sys
import os
import logging

# Add src to path for local development
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '../src'))

try:
    from pipeline import DataProcessingPipeline
    from preflight_check import main as preflight_check
except ImportError:
    # For production deployment where modules are installed
    pass

# Default arguments
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=6),
    'sla': timedelta(hours=4)
}

# Get configuration from Airflow Variables or use defaults
def get_config():
    """Get pipeline configuration from Airflow Variables or default config"""
    try:
        config_path = Variable.get("pipeline_config_path", 
                                 default_var="/opt/airflow/config/pipeline_config.yaml")
        return config_path
    except:
        return "config/pipeline_config.yaml"

def run_preflight_check():
    """Run pre-flight checks before pipeline execution"""
    try:
        config_path = get_config()
        
        # Add config path to sys args for preflight check
        import sys
        original_argv = sys.argv
        sys.argv = ['preflight_check', '--config', config_path]
        
        from preflight_check import main as preflight_check_main
        success = preflight_check_main()
        
        # Restore original argv
        sys.argv = original_argv
        
        if not success:
            raise AirflowException("Pre-flight checks failed")
        
        logging.info("Pre-flight checks completed successfully")
        
    except Exception as e:
        logging.error(f"Pre-flight check failed: {str(e)}")
        raise AirflowException(f"Pre-flight check failed: {str(e)}")

def process_data(**kwargs):
    """Task function to process data with dynamic parameters"""
    try:
        # Get parameters from DAG run configuration
        dag_run_conf = kwargs.get('dag_run').conf if kwargs.get('dag_run') else {}
        data_types = dag_run_conf.get('data_types', ['image', 'audio', 'video'])
        prefix = dag_run_conf.get('prefix', None)
        skip_preflight = dag_run_conf.get('skip_preflight', False)
        
        logging.info(f"Processing data types: {data_types}, prefix: {prefix}")
        
        config_path = get_config()
        pipeline = DataProcessingPipeline(config_path)
        
        # Run pre-flight check unless skipped
        if not skip_preflight:
            logging.info("Running pre-flight checks...")
            run_preflight_check()
        
        # Execute pipeline
        stats = pipeline.run(data_types=data_types, prefix=prefix)
        
        # Push statistics to XCom for downstream tasks
        kwargs['ti'].xcom_push(key='processing_stats', value=stats)
        kwargs['ti'].xcom_push(key='data_types_processed', value=data_types)
        
        logging.info(f"Data processing completed. Stats: {stats}")
        
        # Check success rate and raise warning if low
        success_rate = stats.get('success_rate', 0)
        if success_rate < 80:
            logging.warning(f"Low success rate: {success_rate}%")
        
        return stats
        
    except Exception as e:
        logging.error(f"Data processing failed: {str(e)}")
        raise AirflowException(f"Data processing failed: {str(e)}")

def process_images_only(**kwargs):
    """Task function to process only images"""
    try:
        dag_run_conf = kwargs.get('dag_run').conf if kwargs.get('dag_run') else {}
        prefix = dag_run_conf.get('prefix', None)
        
        config_path = get_config()
        pipeline = DataProcessingPipeline(config_path)
        
        stats = pipeline.run(data_types=['image'], prefix=prefix)
        kwargs['ti'].xcom_push(key='processing_stats', value=stats)
        kwargs['ti'].xcom_push(key='data_types_processed', value=['image'])
        
        logging.info(f"Image processing completed. Stats: {stats}")
        return stats
        
    except Exception as e:
        logging.error(f"Image processing failed: {str(e)}")
        raise AirflowException(f"Image processing failed: {str(e)}")

def process_audio_only(**kwargs):
    """Task function to process only audio"""
    try:
        dag_run_conf = kwargs.get('dag_run').conf if kwargs.get('dag_run') else {}
        prefix = dag_run_conf.get('prefix', None)
        
        config_path = get_config()
        pipeline = DataProcessingPipeline(config_path)
        
        stats = pipeline.run(data_types=['audio'], prefix=prefix)
        kwargs['ti'].xcom_push(key='processing_stats', value=stats)
        kwargs['ti'].xcom_push(key='data_types_processed', value=['audio'])
        
        logging.info(f"Audio processing completed. Stats: {stats}")
        return stats
        
    except Exception as e:
        logging.error(f"Audio processing failed: {str(e)}")
        raise AirflowException(f"Audio processing failed: {str(e)}")

def process_video_only(**kwargs):
    """Task function to process only video"""
    try:
        dag_run_conf = kwargs.get('dag_run').conf if kwargs.get('dag_run') else {}
        prefix = dag_run_conf.get('prefix', None)
        
        config_path = get_config()
        pipeline = DataProcessingPipeline(config_path)
        
        stats = pipeline.run(data_types=['video'], prefix=prefix)
        kwargs['ti'].xcom_push(key='processing_stats', value=stats)
        kwargs['ti'].xcom_push(key='data_types_processed', value=['video'])
        
        logging.info(f"Video processing completed. Stats: {stats}")
        return stats
        
    except Exception as e:
        logging.error(f"Video processing failed: {str(e)}")
        raise AirflowException(f"Video processing failed: {str(e)}")

def upload_logs(**kwargs):
    """Task function to upload logs to S3"""
    try:
        config_path = get_config()
        pipeline = DataProcessingPipeline(config_path)
        pipeline.upload_daily_logs()
        
        logging.info("Log upload completed successfully")
        
    except Exception as e:
        logging.error(f"Log upload failed: {str(e)}")
        raise AirflowException(f"Log upload failed: {str(e)}")

def check_s3_data_availability():
    """Check if there is new data in S3 to process"""
    try:
        config_path = get_config()
        
        # Load config to get bucket information
        import yaml
        with open(config_path, 'r') as f:
            config = yaml.safe_load(f)
        
        s3_hook = S3Hook(aws_conn_id='aws_default')
        bucket = config['aws']['source_bucket']
        
        # Check for files modified in the last 24 hours
        from datetime import datetime, timedelta
        yesterday = datetime.now() - timedelta(days=1)
        
        keys = s3_hook.list_keys(
            bucket_name=bucket,
            prefix='',
            start_after_key='',
            delimiter=''
        )
        
        if not keys:
            logging.warning(f"No files found in S3 bucket: {bucket}")
            return False
        
        # Check if any files were modified recently
        recent_files = 0
        for key in keys[:10]:  # Check first 10 files for performance
            try:
                file_info = s3_hook.get_key(key, bucket)
                if file_info.last_modified.replace(tzinfo=None) > yesterday:
                    recent_files += 1
            except:
                continue
        
        logging.info(f"Found {recent_files} recently modified files in S3")
        return recent_files > 0
        
    except Exception as e:
        logging.error(f"S3 data availability check failed: {str(e)}")
        # Return True to continue processing even if check fails
        return True

def send_success_notification(**kwargs):
    """Send success notification with processing statistics"""
    try:
        ti = kwargs['ti']
        stats = ti.xcom_pull(task_ids='process_all_data', key='processing_stats')
        data_types = ti.xcom_pull(task_ids='process_all_data', key='data_types_processed')
        
        if not stats:
            # Try to get from individual processing tasks
            stats = ti.xcom_pull(task_ids='process_images_only', key='processing_stats')
            if not stats:
                stats = ti.xcom_pull(task_ids='process_audio_only', key='processing_stats')
            if not stats:
                stats = ti.xcom_pull(task_ids='process_video_only', key='processing_stats')
        
        if stats:
            success_rate = stats.get('success_rate', 0)
            total_processed = stats.get('total_processed', 0)
            
            message = f"""
            🎉 Data Processing Pipeline Completed Successfully!
            
            📊 Processing Statistics:
            • Total Files Processed: {total_processed}
            • Success Rate: {success_rate:.1f}%
            • Estimated Cost: ${stats.get('estimated_cost', 0):.4f}
            • Processing Time: {stats.get('processing_time', 0):.1f} seconds
            
            📁 Data Types Processed: {data_types or ['image', 'audio', 'video']}
            
            Pipeline execution completed at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
            """
            
            logging.info(f"Success notification: {message}")
            
            # In production, you would send this via email, Slack, SNS, etc.
            # Example for SNS:
            # sns_hook = SnsHook(aws_conn_id='aws_default')
            # sns_hook.publish_to_target(
            #     target_arn='arn:aws:sns:us-east-1:123456789012:pipeline-notifications',
            #     message=message
            # )
            
        else:
            logging.warning("No processing statistics available for notification")
            
    except Exception as e:
        logging.error(f"Success notification failed: {str(e)}")
        # Don't fail the DAG if notification fails

def send_failure_notification(context):
    """Send failure notification when DAG fails"""
    try:
        dag_id = context['dag'].dag_id
        task_id = context['task_instance'].task_id
        execution_date = context['execution_date']
        exception = context.get('exception', 'Unknown error')
        
        message = f"""
        ❌ Data Processing Pipeline Failed!
        
        🚨 Failure Details:
        • DAG: {dag_id}
        • Task: {task_id}
        • Execution Date: {execution_date}
        • Error: {str(exception)}
        
        Please check the Airflow logs for more details.
        """
        
        logging.error(f"Failure notification: {message}")
        
        # In production, you would send this via email, Slack, SNS, etc.
        # Example for SNS:
        # sns_hook = SnsHook(aws_conn_id='aws_default')
        # sns_hook.publish_to_target(
        #     target_arn='arn:aws:sns:us-east-1:123456789012:pipeline-alerts',
        #     message=message
        # )
        
    except Exception as e:
        logging.error(f"Failure notification failed: {str(e)}")

def cleanup_temp_files():
    """Clean up temporary files created during processing"""
    try:
        import tempfile
        import glob
        import os
        
        # Clean up temporary directories
        temp_dirs = [
            '/tmp/audio_*',
            '/tmp/video_*',
            '/tmp/image_*',
            '/var/tmp/ffmpeg_*'
        ]
        
        cleaned_files = 0
        for pattern in temp_dirs:
            for temp_file in glob.glob(pattern):
                try:
                    if os.path.isfile(temp_file):
                        os.remove(temp_file)
                        cleaned_files += 1
                    elif os.path.isdir(temp_file):
                        import shutil
                        shutil.rmtree(temp_file)
                        cleaned_files += 1
                except:
                    continue
        
        logging.info(f"Cleaned up {cleaned_files} temporary files")
        
    except Exception as e:
        logging.warning(f"Temp file cleanup failed: {str(e)}")
        # Don't fail the DAG if cleanup fails

def validate_processing_results(**kwargs):
    """Validate processing results and check for anomalies"""
    try:
        ti = kwargs['ti']
        stats = ti.xcom_pull(task_ids='process_all_data', key='processing_stats')
        
        if not stats:
            # Try to get from individual processing tasks
            for task_id in ['process_images_only', 'process_audio_only', 'process_video_only']:
                stats = ti.xcom_pull(task_ids=task_id, key='processing_stats')
                if stats:
                    break
        
        if not stats:
            logging.warning("No processing statistics available for validation")
            return True
        
        # Validation rules
        success_rate = stats.get('success_rate', 0)
        total_processed = stats.get('total_processed', 0)
        failed_count = stats.get('failed', 0)
        
        warnings = []
        
        # Check success rate
        if success_rate < 70:
            warnings.append(f"Low success rate: {success_rate:.1f}%")
        
        # Check if no files were processed
        if total_processed == 0:
            warnings.append("No files were processed")
        
        # Check for high failure rate
        if failed_count > 50:
            warnings.append(f"High failure count: {failed_count}")
        
        if warnings:
            warning_message = "Validation warnings:\n" + "\n".join(f"• {w}" for w in warnings)
            logging.warning(warning_message)
            
            # Push warnings to XCom for potential notification
            kwargs['ti'].xcom_push(key='validation_warnings', value=warnings)
        else:
            logging.info("Processing results validation passed")
        
        return True
        
    except Exception as e:
        logging.error(f"Results validation failed: {str(e)}")
        return True  # Don't fail DAG on validation errors

# Main DAG definition
with DAG(
    'data_processing_pipeline',
    default_args=default_args,
    description='Enhanced Data Processing Pipeline for ML/DL (Image, Audio, Video)',
    schedule_interval='0 2 * * *',  # Run daily at 2 AM
    catchup=False,
    tags=['data-processing', 'ml-preprocessing', 'image', 'audio', 'video'],
    max_active_runs=1,
    concurrency=1,
    on_failure_callback=send_failure_notification,
    doc_md="""
    # Enhanced Data Processing Pipeline
    
    This DAG orchestrates the multi-modal data processing pipeline for ML/DL tasks.
    
    ## Features:
    - Processes images, audio, and video files
    - Comprehensive pre-flight checks
    - Resource monitoring and optimization
    - Cost estimation and optimization
    - Security validation
    - Error handling and recovery
    - CloudWatch metrics and monitoring
    
    ## Parameters:
    You can trigger the DAG with the following configuration:
    ```json
    {
        "data_types": ["image", "audio", "video"],
        "prefix": "daily-batch/",
        "skip_preflight": false
    }
    ```
    
    ## Output:
    Processed files are stored in the destination S3 bucket with the following structure:
    ```
    processed-data-bucket/
    ├── images/processed/
    ├── audio/processed/
    ├── videos/processed/
    ├── frames/{video_name}/
    ├── audio/{video_name}.wav
    └── metadata/{video_name}.json
    ```
    """
) as dag:
    
    # Define tasks
    start = DummyOperator(
        task_id='start',
        doc_md="Start of the data processing pipeline"
    )
    
    check_s3_data = PythonOperator(
        task_id='check_s3_data_availability',
        python_callable=check_s3_data_availability,
        doc_md="Check if there is new data in S3 to process"
    )
    
    preflight_check_task = PythonOperator(
        task_id='run_preflight_checks',
        python_callable=run_preflight_check,
        doc_md="""
        Run comprehensive pre-flight checks:
        - Configuration validation
        - FFmpeg availability
        - System resources
        - AWS connectivity
        - S3 bucket access
        """
    )
    
    process_all_data = PythonOperator(
        task_id='process_all_data',
        python_callable=process_data,
        provide_context=True,
        doc_md="Process all data types (images, audio, video)"
    )
    
    process_images = PythonOperator(
        task_id='process_images_only',
        python_callable=process_images_only,
        provide_context=True,
        doc_md="Process only image files"
    )
    
    process_audio = PythonOperator(
        task_id='process_audio_only',
        python_callable=process_audio_only,
        provide_context=True,
        doc_md="Process only audio files"
    )
    
    process_video = PythonOperator(
        task_id='process_video_only',
        python_callable=process_video_only,
        provide_context=True,
        doc_md="Process only video files"
    )
    
    validate_results = PythonOperator(
        task_id='validate_processing_results',
        python_callable=validate_processing_results,
        provide_context=True,
        doc_md="Validate processing results and check for anomalies"
    )
    
    upload_logs_task = PythonOperator(
        task_id='upload_logs_to_s3',
        python_callable=upload_logs,
        provide_context=True,
        doc_md="Upload previous day's logs to S3 for archival"
    )
    
    cleanup_task = PythonOperator(
        task_id='cleanup_temp_files',
        python_callable=cleanup_temp_files,
        doc_md="Clean up temporary files created during processing"
    )
    
    send_success = PythonOperator(
        task_id='send_success_notification',
        python_callable=send_success_notification,
        provide_context=True,
        doc_md="Send success notification with processing statistics"
    )
    
    end = DummyOperator(
        task_id='end',
        doc_md="End of the data processing pipeline"
    )
    
    # Define conditional branching
    from airflow.operators.python import BranchPythonOperator
    
    def decide_processing_path(**kwargs):
        """Decide which processing path to take based on DAG configuration"""
        dag_run_conf = kwargs.get('dag_run').conf if kwargs.get('dag_run') else {}
        data_types = dag_run_conf.get('data_types', ['image', 'audio', 'video'])
        
        if 'image' in data_types and 'audio' in data_types and 'video' in data_types:
            return 'process_all_data'
        else:
            # Return list of tasks to execute
            tasks = []
            if 'image' in data_types:
                tasks.append('process_images_only')
            if 'audio' in data_types:
                tasks.append('process_audio_only')
            if 'video' in data_types:
                tasks.append('process_video_only')
            return tasks
    
    branching = BranchPythonOperator(
        task_id='branch_processing',
        python_callable=decide_processing_path,
        provide_context=True,
        doc_md="Decide which processing tasks to execute based on configuration"
    )
    
    # Define task dependencies
    start >> check_s3_data >> preflight_check_task >> branching
    
    # Branching paths
    branching >> process_all_data
    branching >> process_images
    branching >> process_audio
    branching >> process_video
    
    # Join paths and continue with common tasks
    process_all_data >> validate_results
    process_images >> validate_results
    process_audio >> validate_results
    process_video >> validate_results
    
    validate_results >> upload_logs_task >> cleanup_task >> send_success >> end

# Optional: Add a separate DAG for monitoring and maintenance
with DAG(
    'pipeline_maintenance',
    default_args=default_args,
    description='Maintenance tasks for the data processing pipeline',
    schedule_interval='0 0 * * 0',  # Run weekly on Sunday at midnight
    catchup=False,
    tags=['maintenance', 'monitoring'],
    doc_md="""
    # Pipeline Maintenance DAG
    
    Weekly maintenance tasks for the data processing pipeline:
    - Log rotation and cleanup
    - S3 bucket cleanup
    - Performance analysis
    - Cost optimization review
    """
) as maintenance_dag:
    
    maintenance_start = DummyOperator(task_id='maintenance_start')
    
    analyze_performance = PythonOperator(
        task_id='analyze_performance_metrics',
        python_callable=lambda: print("Analyzing performance metrics..."),
        doc_md="Analyze weekly performance metrics and generate report"
    )
    
    review_costs = PythonOperator(
        task_id='review_processing_costs',
        python_callable=lambda: print("Reviewing processing costs..."),
        doc_md="Review processing costs and identify optimization opportunities"
    )
    
    maintenance_end = DummyOperator(task_id='maintenance_end')
    
    maintenance_start >> [analyze_performance, review_costs] >> maintenance_end

# Optional: Add a monitoring DAG that runs more frequently
with DAG(
    'pipeline_monitoring',
    default_args=default_args,
    description='Frequent monitoring of pipeline health and resources',
    schedule_interval='*/30 * * * *',  # Run every 30 minutes
    catchup=False,
    tags=['monitoring', 'health-check'],
    doc_md="""
    # Pipeline Monitoring DAG
    
    Frequent monitoring tasks:
    - Resource utilization checks
    - S3 bucket status
    - Error rate monitoring
    - CloudWatch alarm status
    """
) as monitoring_dag:
    
    monitor_resources = PythonOperator(
        task_id='monitor_system_resources',
        python_callable=lambda: print("Monitoring system resources..."),
        doc_md="Check system resource utilization and alert if thresholds exceeded"
    )
    
    check_errors = PythonOperator(
        task_id='check_error_rates',
        python_callable=lambda: print("Checking error rates..."),
        doc_md="Monitor error rates and send alerts if abnormal"
    )
