#!/bin/sh

# delete non-rdf files
find /data/rdf-files/preload -name "*.txt*" -exec sudo rm {} \;