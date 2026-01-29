#!/bin/sh

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

DATASET_URL="https://ndownloader.figshare.com/files/30718538"
DATASET_DIR="source-files/covid"
EXTRACT_DIR="$DATASET_DIR/tmp"
DATASET_FILE="$EXTRACT_DIR/dimensions-covid19-export.zip"

RDF_FOLDER="$SCRIPT_DIR/source-files"

LINES_PER_FILE=5000

# cd to project root directoy
cd "$SCRIPT_DIR/../.."

mkdir -p "$DATASET_DIR"
mkdir -p "$EXTRACT_DIR"

if [ ! -f "$DATASET_FILE" ] || [ ! -s "$DATASET_FILE" ]; then
    echo "downloading example dataset from '$DATASET_URL' to '$DATASET_FILE'"
    curl --location --output "$DATASET_FILE" "$DATASET_URL"
    
    # Check if download was successful
    if [ ! -s "$DATASET_FILE" ]; then
        echo "ERROR: Download failed or file is empty."
        echo "The dataset URL may be outdated or unavailable."
        echo "Please check https://dimensions.figshare.com/ for the latest dataset."
        exit 1
    fi
    echo "Download complete: $(ls -lh "$DATASET_FILE" | awk '{print $5}')"
else 
    echo "example dataset from '$DATASET_URL' is already available at '$DATASET_FILE' ($(ls -lh "$DATASET_FILE" | awk '{print $5}'))"
fi

echo "extracting archive file"
unzip -u -j -n "$DATASET_FILE" -d "$EXTRACT_DIR"

echo; echo

echo "original dataset files:"
ls -l "$EXTRACT_DIR"

echo; echo

echo "removing existing CSV files"
rm -f $DATASET_DIR/*.csv

echo; echo

echo "splitting CSV files into max $LINES_PER_FILE lines per file"
csvfiles=$(find "$EXTRACT_DIR" -name "*.csv")
for csvfile in $csvfiles; do
    echo "splitting CSV file '$csvfile'"
    partname=$(basename $csvfile .csv)
    python3 "$SCRIPT_DIR/split-csv.py" "$csvfile" "$DATASET_DIR" "$partname" "$LINES_PER_FILE"
done

echo; echo

echo "copying additional source files"
if [ -d "$RDF_FOLDER" ] && [ "$(ls -A $RDF_FOLDER 2>/dev/null)" ]; then
    cp $RDF_FOLDER/* "$DATASET_DIR" 2>/dev/null || echo "No additional files to copy"
else
    echo "No additional source files directory found at $RDF_FOLDER"
fi

echo; echo

echo "final source files:"
ls -l "$DATASET_DIR"

echo; echo

# uncomment if you want to upload the source files to a S3 bucket created by the ETL pipeline CloudFormation stack (if no specific S3 bucket is provided via the .env file)

#echo "upload all source files to S3 for use in the ETL pipeline using the following command:"
#echo "(make sure to use the proper target S3 bucket for source files)"
#bucketname=$(aws s3api list-buckets --query "Buckets[].[Name]" --output text|grep etlpipelinestack|grep sourcebucket)
#echo "aws s3 cp $DATASET_DIR/ s3://$bucketname --recursive --include \"*\" --exclude \"tmp/*\""