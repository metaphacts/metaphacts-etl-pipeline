# User Files

This folder contains files that can be supplied by the user of the ETL pipeline. The files may be copied to the ingestion instance or used as lambda implementation.

## Supported Files

The following sections describe the supported files in this folder.

### GraphDB license

Add a valid GraphDB license as file `graphdb.license` to enable GraphDB Preload and GraphDB (the data ingestion part of the pipeline).
If omitted, the pipeline will only transform the data into RDF and load it to the EC2 instance. Ingesting the RDF data into GraphDB only works with a valid GraphDB licence. See the [GraphDB Licensing Guide](https://graphdb.ontotext.com/documentation/11.2/set-up-your-license.html) for details.
