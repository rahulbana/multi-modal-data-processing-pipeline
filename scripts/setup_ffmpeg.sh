# Create setup script: scripts/setup_ffmpeg.sh
#!/bin/bash
echo "Installing FFmpeg..."

# For Amazon Linux 2
sudo yum update -y
sudo yum install -y amazon-linux-extras
sudo amazon-linux-extras install epel -y
sudo yum install -y ffmpeg ffmpeg-devel

# Verify installation
ffmpeg -version

# Add to requirements.txt
ffmpeg-python==0.2.0