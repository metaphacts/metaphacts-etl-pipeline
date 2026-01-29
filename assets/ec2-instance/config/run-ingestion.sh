#!/bin/bash

RUNINGESTION_DIR=/home/ec2-user/ec2-instance/run-ingestion.d
export RUNINGESTION_DIR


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

# fetch RDF files from S3
./fetch-rdf-files.sh "$RDF_BUCKET"

# optional clean up scripts
for f in $(ls -1 "$RUNINGESTION_DIR"/*.sh); do
  echo "executing $f"
  bash "$f"
done

echo "starting ingestion of RDF data into a database"

cd /home/ec2-user/ingestion/docker-compose-graphdb-preloading


sudo docker compose up -d

sudo docker ps
sudo docker stats --no-stream


# Check if the graphdb-preload container is running and wait until it is done
while [ "$(sudo docker ps -f 'name=graphdb-preload' --format '{{.Names}}' | wc -l)" -eq 1 ]; do
  echo "Preloading is still running"
  sleep 60
done


echo "Preloading is done, start hosting the graphdb database"
sudo docker stats --no-stream

cd /home/ec2-user/ingestion/docker-compose-graphdb
sudo docker compose up -d

