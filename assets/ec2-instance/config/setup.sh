#!/bin/bash

ASSETS_DIR=/home/ec2-user/ec2-instance
INGESTION_DIR=/home/ec2-user/ingestion
SETUP_DIR=/home/ec2-user/ec2-instance/setup.d
export ASSETS_DIR INGESTION_DIR SETUP_DIR
sudo mkdir -p "$INGESTION_DIR"
sudo chown ec2-user "$INGESTION_DIR"
sudo chmod -R ug+w "$INGESTION_DIR"

# prepare log file
LOG_FILE=/home/ec2-user/ingestion/instance-setup.log
mkdir -p $(dirname "$LOG_FILE")
# redirect all output via tee to a file in addition to the terminal
exec > >(tee "$LOG_FILE") 2>&1

echo "setting up RDF ingestion stage"

# copy all docker-compose files into the ingestion directory
if [ -d "$ASSETS_DIR/docker-compose-redis-conf" ]; then
  cp -r "$ASSETS_DIR/docker-compose-redis-conf" "$INGESTION_DIR/docker-compose-redis"
else
  echo "Warning: docker-compose-redis-conf directory not found"
fi

# copy user-files into ingestion directory
if [ -d "/home/ec2-user/user-files" ] && [ "$(ls -A /home/ec2-user/user-files 2>/dev/null)" ]; then
  cp /home/ec2-user/user-files/* "$INGESTION_DIR/" 2>/dev/null || echo "No user files to copy"
else
  echo "Warning: user-files directory not found or empty"
fi


cp -r "$ASSETS_DIR/docker-compose-graphdb" "$INGESTION_DIR/"
if [ -f "$ASSETS_DIR/user-files/docker-compose-graphdb/.env" ]; then
  cp "$ASSETS_DIR/user-files/docker-compose-graphdb/.env" "$INGESTION_DIR/docker-compose-graphdb/.env"
fi
if [ -f "$ASSETS_DIR/user-files/docker-compose-graphdb/docker-compose.override.yml" ]; then
  cp "$ASSETS_DIR/user-files/docker-compose-graphdb/docker-compose.override.yml" "$INGESTION_DIR/docker-compose-graphdb/docker-compose.override.yml"
fi

cp -r "$ASSETS_DIR/docker-compose-graphdb-preloading" "$INGESTION_DIR/"
if [ -f "$ASSETS_DIR/user-files/docker-compose-graphdb-preloading/.env" ]; then
  cp "$ASSETS_DIR/user-files/docker-compose-graphdb-preloading/.env" "$INGESTION_DIR/docker-compose-graphdb-preloading/.env"
fi
if [ -f "$ASSETS_DIR/user-files/docker-compose-graphdb-preloading/docker-compose.override.yml" ]; then
  cp "$ASSETS_DIR/user-files/docker-compose-graphdb-preloading/docker-compose.override.yml" "$INGESTION_DIR/docker-compose-graphdb-preloading/docker-compose.override.yml"
fi

# create dummy graphdb license file
touch /home/ec2-user/ingestion/graphdb.license
if [ -f "$ASSETS_DIR/user-files/graphdb.license" ]; then
  cp "$ASSETS_DIR/user-files/graphdb.license" "$INGESTION_DIR/graphdb.license"
fi

echo "Creating RDF and DB folders"


sudo mkdir -p /data/rdf-files
sudo chown ec2-user:ec2-user /data/rdf-files
sudo chmod g+w /data/rdf-files

sudo mkdir -p /data/db-files
sudo chown ec2-user:ec2-user /data/db-files
sudo chmod g+w /data/db-files

# Directory where all RDF files for the preload are stored 
sudo mkdir /data/rdf-files/preload
# Directory to import RDF files when GraphDB is running
sudo mkdir /data/rdf-files/import 
ls -l /data/

# create graphdb repository config file
sudo mkdir -p /data/db-files/graphdb-home/data/repositories/metaphactory
sudo cp /home/ec2-user/ec2-instance/docker-compose-graphdb-preloading/graphdb-repository-config.ttl /data/db-files/graphdb-home/data/repositories/metaphactory/config.ttl