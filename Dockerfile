# Use official Python base image
FROM python:3.9

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y python3-pip && rm -rf /var/lib/apt/lists/*

COPY . .

# ✅ Pass DOT_ENV dynamically (like PYTHON_PATH)
ARG DOT_ENV=.env.docker
RUN make deps PYTHON_PATH=python3 DOT_ENV=${DOT_ENV} && make install PYTHON_PATH=python3

# Set default environment variables
ENV PYTHONUNBUFFERED=1

# Default command
CMD ["make", "start", "PYTHON_PATH=python3", "DOT_ENV=.env.docker"]