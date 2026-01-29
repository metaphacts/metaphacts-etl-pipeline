#!/bin/bash

# prepare log file
LOG_FILE=/home/ec2-user/ingestion/instance.log
mkdir -p $(dirname "$LOG_FILE")
# redirect all output via tee to a file in addition to the terminal
exec > >(tee "$LOG_FILE") 2>&1

# the S3 bucket with the RDF files to ingest can either be
# provided as an environment variable or as first parameter
if [ -z "$RDF_BUCKET" ]; then
    RDF_BUCKET="$1"
fi

date
echo "Fetching RDF files"

if [ -z "$RDF_BUCKET" ]; then
    echo "ERROR: no RDF_BUCKET specified from which to copy RDF files to ingest!"
    exit 10
fi


# download RDF files from S3 bucket
sudo aws s3 sync --quiet "s3://$RDF_BUCKET" /data/rdf-files/preload


