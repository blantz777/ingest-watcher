#!/bin/bash
~/ingest/scripts/fetch-httrack.sh arrowverse "https://arrow.fandom.com/wiki/Arrowverse_Wiki" -O ~/ingest/staging/arrowverse -r3 "+arrow.fandom.com/wiki/*" "-arrow.fandom.com/wiki/Special:*" --mirror
curl -s -X POST http://localhost:8081/ingest/run/arrowverse
