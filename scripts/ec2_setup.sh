#!/bin/bash

# Update system and install dependencies
sudo yum update -y
sudo yum install -y epel-release
sudo yum install -y ffmpeg ffmpeg-devel python3-devel gcc-c++

# Install Python dependencies
pip3 install boto3 opencv-python pillow numpy PyYAML librosa soundfile noisereduce pydub scipy ffmpeg-python psutil jsonschema

# Optimize system for high I/O
echo 'vm.swappiness=10' | sudo tee -a /etc/sysctl.conf
echo 'vm.dirty_ratio=15' | sudo tee -a /etc/sysctl.conf
echo 'vm.dirty_background_ratio=5' | sudo tee -a /etc/sysctl.conf

# Increase file descriptor limits
echo '* soft nofile 65536' | sudo tee -a /etc/security/limits.conf
echo '* hard nofile 65536' | sudo tee -a /etc/security/limits.conf

# Create swap file if needed (for memory-intensive video processing)
sudo dd if=/dev/zero of=/swapfile bs=128M count=16
sudo chmod 600 /swapfile
sudo mkswap /swapfile
sudo swapon /swapfile
echo '/swapfile swap swap defaults 0 0' | sudo tee -a /etc/fstab

# Reboot to apply changes
sudo reboot