#!/bin/sh

TIMESTAMP=$(date --rfc-3339=seconds)

echo "#######################################################"
echo "# Ingestion status at $TIMESTAMP"
echo "#######################################################"
echo

# last log lines
echo "### Recent log entries at $TIMESTAMP"
echo
sudo docker compose logs --tail=30
echo

echo "### Disk use at $TIMESTAMP"
sudo du -sh /data/rdf-files/* /data/db-files/* /data/db-files/graphdb-home/data/repositories/
echo

echo "### Filesystem use at $TIMESTAMP"
df -h
echo

echo "### Docker stats at $TIMESTAMP"
sudo docker stats --no-stream
