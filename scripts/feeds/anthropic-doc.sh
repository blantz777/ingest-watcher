#!/bin/bash
~/ingest/scripts/fetch-httrack.sh anthropic-doc "https://docs.anthropic.com/" -O ~/ingest/staging/anthropic-doc -r3 +*.html -*.css -*.js -*.png --robots=0
