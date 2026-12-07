# Use Python 3.11 slim image as base
FROM python:3.11-slim

# Install system dependencies (DejaVu font for manhwa_organizer posters; libgl1 and
# libglib2.0-0 for OpenCV, which the thumbnail OCR of manhwa_organizer needs)
RUN apt-get update && apt-get install -y --no-install-recommends \
    fonts-dejavu-core \
    libgl1 \
    libglib2.0-0 \
    && rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Copy requirements first to leverage Docker cache
COPY requirements.txt requirements-ocr.txt ./

# Install Python dependencies
RUN pip install --no-cache-dir -r requirements.txt -r requirements-ocr.txt

# Copy application files
COPY youtube_hydrator.py .
COPY cleanup_orphans.py .
COPY manhwa_organizer.py .
#COPY *.py .
#COPY *.md .

# Create cache directory
#RUN mkdir -p /app/cache

# Set environment variables
ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

# Default command
CMD ["python", "youtube_hydrator.py"]