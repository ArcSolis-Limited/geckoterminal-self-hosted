#!/bin/bash
set -e

# Deploy script for GeckoTerminal self-hosted on EC2
# This script is run via SSM on the target instance

INSTALL_DIR="/opt/geckoterminal-self-hosted"

echo "Starting deployment..."

# Ensure directory exists
sudo mkdir -p $INSTALL_DIR
sudo chown ubuntu:ubuntu $INSTALL_DIR

# Copy files from S3
echo "Copying files..."
aws s3 cp $S3_BUCKET/$S3_KEY $INSTALL_DIR --recursive

cd $INSTALL_DIR

# Pull latest images and restart
echo "Pulling Docker images..."
docker-compose pull || true

echo "Restarting services..."
docker-compose down || true
docker-compose up -d --build

# Wait for API to be healthy
echo "Waiting for API to be healthy..."
for i in {1..30}; do
  if curl -s http://localhost:8000/health | grep -q "healthy"; then
    echo "API is healthy!"
    break
  fi
  sleep 2
done

# Check final status
if curl -s http://localhost:8000/health | grep -q "healthy"; then
  echo "Deployment completed successfully!"
  exit 0
else
  echo "ERROR: API health check failed"
  docker-compose logs --tail=50
  exit 1
fi
