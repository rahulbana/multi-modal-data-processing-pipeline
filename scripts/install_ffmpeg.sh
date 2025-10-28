#!/bin/bash

set -e

echo "Installing FFmpeg..."

# For Amazon Linux 2
if [ -f /etc/system-release ]; then
    sudo yum update -y
    sudo yum install -y amazon-linux-extras
    sudo amazon-linux-extras install epel -y
    sudo yum install -y ffmpeg ffmpeg-devel
    
    # Verify installation
    ffmpeg -version
    
    if [ $? -eq 0 ]; then
        echo "FFmpeg installed successfully"
    else
        echo "FFmpeg installation failed, trying alternative method..."
        
        # Alternative installation method
        sudo yum install -y yum-utils
        sudo yum-config-manager --add-repo https://download.docker.com/linux/centos/docker-ce.repo
        sudo yum install -y ffmpeg ffmpeg-devel
    fi
else
    echo "Unsupported operating system. Please install FFmpeg manually."
    exit 1
fi

# Final verification
if command -v ffmpeg &> /dev/null; then
    echo "FFmpeg verification successful:"
    ffmpeg -version | head -n 1
else
    echo "FFmpeg installation failed. Please install manually."
    exit 1
fi