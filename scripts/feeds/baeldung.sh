#!/bin/bash
~/ingest/scripts/fetch-httrack.sh baeldung "https://www.baeldung.com/" -O ~/ingest/staging/baeldung -r2 +*.html --mirror --robots=0
