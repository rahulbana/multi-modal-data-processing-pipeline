#!/bin/bash

set -e

echo "Setting up Data Processing Pipeline environment..."

# Update system
sudo yum update -y

# Install Python 3.8 and development tools
sudo yum install -y python38 python38-pip python38-devel gcc-c++

# Create virtual environment
python3 -m venv /home/ec2-user/data_pipeline_env
source /home/ec2-user/data_pipeline_env/bin/activate

# Install system dependencies
sudo yum install -y epel-release
sudo yum install -y git wget curl

# Install FFmpeg
./scripts/install_ffmpeg.sh

# Install Python packages
pip install -r requirements.txt

# Create necessary directories
sudo mkdir -p /var/log/data_pipeline
sudo chown -R ec2-user:ec2-user /var/log/data_pipeline

# Optimize system settings
echo 'vm.swappiness=10' | sudo tee -a /etc/sysctl.conf
echo 'vm.dirty_ratio=15' | sudo tee -a /etc/sysctl.conf
echo 'vm.dirty_background_ratio=5' | sudo tee -a /etc/sysctl.conf

# Increase file descriptor limits
echo '* soft nofile 65536' | sudo tee -a /etc/security/limits.conf
echo '* hard nofile 65536' | sudo tee -a /etc/security/limits.conf

# Create swap file for memory-intensive processing
sudo dd if=/dev/zero of=/swapfile bs=128M count=16
sudo chmod 600 /swapfile
sudo mkswap /swapfile
sudo swapon /swapfile
echo '/swapfile swap swap defaults 0 0' | sudo tee -a /etc/fstab

# Configure log rotation
sudo tee /etc/logrotate.d/data_pipeline << EOF
/var/log/data_pipeline/*.log {
    daily
    rotate 30
    compress
    delaycompress
    missingok
    notifempty
    create 644 ec2-user ec2-user
}
EOF

echo "Environment setup completed successfully!"
echo "Please run: source /home/ec2-user/data_pipeline_env/bin/activate"