#!/bin/bash
~/ingest/scripts/fetch-httrack.sh qdrant-docs "https://qdrant.tech/documentation/" -O ~/ingest/staging/qdrant-docs -r2 +*.html -*.css -*.js -*.png --robots=0
