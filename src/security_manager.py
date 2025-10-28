import hashlib
import re
from botocore.exceptions import ClientError
from typing import Optional, Tuple
import logging

class SecurityManager:
    """Handle security aspects of the pipeline including validation and sanitization"""
    
    @staticmethod
    def validate_s3_bucket_encryption(s3_client, bucket_name: str) -> Tuple[bool, Optional[str]]:
        """Validate S3 bucket encryption settings"""
        try:
            response = s3_client.get_bucket_encryption(Bucket=bucket_name)
            if 'ServerSideEncryptionConfiguration' in response:
                return True, "Bucket encryption is enabled"
            else:
                return False, "Bucket encryption configuration not found"
        except ClientError as e:
            if e.response['Error']['Code'] == 'ServerSideEncryptionConfigurationNotFoundError':
                return False, "Bucket encryption is not enabled"
            else:
                return False, f"Error checking bucket encryption: {str(e)}"
    
    @staticmethod
    def generate_file_hash(file_data: bytes) -> str:
        """Generate SHA-256 hash for file integrity verification"""
        return hashlib.sha256(file_data).hexdigest()
    
    @staticmethod
    def sanitize_filename(filename: str, max_length: int = 255) -> str:
        """Sanitize filename to prevent path traversal attacks and ensure safety"""
        if not filename:
            return "unknown_file"
        
        # Remove path traversal attempts
        filename = re.sub(r'\.\./|\.\.\\', '', filename)
        
        # Remove special characters that could be dangerous
        filename = re.sub(r'[^\w\.\-]', '_', filename)
        
        # Limit filename length
        if len(filename) > max_length:
            name, ext = SecurityManager._split_filename(filename)
            max_name_length = max_length - len(ext) - 1
            filename = name[:max_name_length] + ext
        
        return filename
    
    @staticmethod
    def _split_filename(filename: str) -> Tuple[str, str]:
        """Split filename into name and extension"""
        if '.' in filename:
            name, ext = filename.rsplit('.', 1)
            return name, '.' + ext
        return filename, ''
    
    @staticmethod
    def validate_file_extension(filename: str, allowed_extensions: list) -> bool:
        """Validate file extension against allowed list"""
        if not filename or '.' not in filename:
            return False
        
        file_ext = '.' + filename.rsplit('.', 1)[1].lower()
        return file_ext in [ext.lower() for ext in allowed_extensions]
    
    @staticmethod
    def check_file_size(file_size: int, max_size_gb: float) -> bool:
        """Check if file size is within acceptable limits"""
        max_size_bytes = max_size_gb * 1024 * 1024 * 1024
        return file_size <= max_size_bytes
    
    @staticmethod
    def scan_for_malicious_patterns(file_data: bytes, filename: str) -> Tuple[bool, Optional[str]]:
        """Basic scan for potentially malicious patterns in files"""
        # Convert to string for pattern matching (be careful with binary files)
        try:
            content_str = file_data.decode('utf-8', errors='ignore')
            
            # Check for suspicious patterns
            suspicious_patterns = [
                (r'<script.*?>.*?</script>', 'JavaScript code detected'),
                (r'<\?php.*?\?>', 'PHP code detected'),
                (r'@echo.*off', 'Batch script detected'),
                (r'powershell.*-enc', 'Encoded PowerShell command detected')
            ]
            
            for pattern, description in suspicious_patterns:
                if re.search(pattern, content_str, re.IGNORECASE | re.DOTALL):
                    return False, f"Potential security issue: {description}"
            
            return True, "File appears safe"
            
        except Exception as e:
            logging.warning(f"Could not scan file {filename} for patterns: {e}")
            return True, "Scan skipped due to binary content"
    
    @staticmethod
    def get_security_report(s3_client, buckets: list, files_processed: int) -> Dict:
        """Generate comprehensive security report"""
        report = {
            'timestamp': __import__('datetime').datetime.now().isoformat(),
            'buckets': {},
            'files_processed': files_processed,
            'security_checks_passed': 0,
            'security_checks_failed': 0
        }
        
        # Check bucket encryption
        for bucket in buckets:
            is_encrypted, message = SecurityManager.validate_s3_bucket_encryption(s3_client, bucket)
            report['buckets'][bucket] = {
                'encryption_enabled': is_encrypted,
                'message': message
            }
            
            if is_encrypted:
                report['security_checks_passed'] += 1
            else:
                report['security_checks_failed'] += 1
        
        return report
