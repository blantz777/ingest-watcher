#!/bin/bash
~/ingest/scripts/fetch-httrack.sh anthropic-docs "https://docs.anthropic.com/" -O ~/ingest/staging/anthropic-docs -r3 +*.html -*.css -*.js -*.png --robots=0
