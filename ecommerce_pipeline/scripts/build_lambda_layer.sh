#!/bin/bash
# build_lambda_layer.sh — Build the Lambda dependency layer
# ==========================================================
#
# WHY THIS STEP IS NECESSARY:
#   Lambda runs on Amazon Linux 2 (x86_64). Your local Mac is darwin/arm64
#   or darwin/x86_64. Binary Python packages (psycopg2-binary, pandas) compile
#   native C extensions for the host platform.
#
#   If you pip install psycopg2-binary on a Mac and zip it up for Lambda:
#       → ImportError: /var/task/psycopg2/_psycopg.cpython-311-darwin.so:
#         cannot execute binary file: Exec format error
#
#   Solution: compile the packages INSIDE a container that matches Lambda's
#   runtime environment. The official Lambda runtime image is:
#       public.ecr.aws/lambda/python:3.11
#
# WHAT IS A LAMBDA LAYER?
#   A layer is a ZIP file with this exact structure:
#       python/
#       python/lib/
#       python/lib/python3.11/
#       python/lib/python3.11/site-packages/
#       python/lib/python3.11/site-packages/psycopg2/
#       python/lib/python3.11/site-packages/pandas/
#       ...
#
#   Lambda mounts layers at /opt/. Python's sys.path includes /opt/python,
#   so `import psycopg2` works as if you'd installed it locally.
#
#   Layer limits: max 5 layers per function, max 250MB unzipped total.
#   Our layer: psycopg2(~5MB) + pandas(~30MB) + faker(~2MB) = ~37MB ✓
#
# ALTERNATIVES TO DOCKER BUILD:
#   1. pip install --platform manylinux2014_x86_64 --only-binary :all:
#      Works for pure Python and many binary packages on newer pip versions.
#      Simpler than Docker but not all packages support manylinux wheels.
#
#   2. AWS Lambda Powertools Layer (for observability features).
#      Pre-built layers from AWS — reference by ARN, no build step.
#
#   3. Lambda container images: instead of a ZIP + layer, package everything
#      in a Docker container image (up to 10GB). Eliminates the layer size
#      limit but adds ECR cost and slower cold starts.
#
# REQUIREMENTS: Docker must be running locally.
# COST: Zero — runs locally, no AWS charges.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
LAYER_DIR="$PROJECT_DIR/lambda_layers/dependencies"
OUTPUT_ZIP="$PROJECT_DIR/lambda_layers/dependencies_layer.zip"

echo "Building Lambda dependency layer..."
echo "Project dir: $PROJECT_DIR"
echo "Layer output dir: $LAYER_DIR"

# Clean previous build
rm -rf "$LAYER_DIR/python"
mkdir -p "$LAYER_DIR/python"

# Build using the official Lambda Python 3.11 runtime image.
# --platform linux/amd64: force x86_64 even on Apple Silicon Macs.
# -v: mount the local layer directory into the container.
# The pip install runs INSIDE the container = correct Linux binaries.
docker run \
  --rm \
  --platform linux/amd64 \
  -v "$LAYER_DIR:/layer" \
  public.ecr.aws/lambda/python:3.11 \
  pip install \
    --target /layer/python \
    --no-cache-dir \
    psycopg2-binary==2.9.9 \
    pandas==2.2.2 \
    faker==24.3.0 \
    boto3==1.34.100

echo "Installed packages:"
ls "$LAYER_DIR/python"

# Also copy the db_utils module into the layer so stream_processor can import it
cp -r "$PROJECT_DIR/lambda_functions/db_utils" "$LAYER_DIR/python/"
echo "Copied db_utils into layer"

echo ""
echo "Layer build complete."
echo "Directory size: $(du -sh "$LAYER_DIR/python" | cut -f1)"
echo ""
echo "CDK will ZIP this directory automatically when you run 'cdk deploy'."
echo "The lambda_layers/dependencies directory is referenced in compute_stack.py:"
echo "  lambda_.Code.from_asset('lambda_layers/dependencies')"
echo ""
echo "To verify the layer works:"
echo "  docker run --rm -v $LAYER_DIR/python:/opt/python public.ecr.aws/lambda/python:3.11 python -c 'import psycopg2; print(psycopg2.__version__)'"
