#!/bin/bash
~/ingest/scripts/fetch-httrack.sh marvel-database "https://marvel.fandom.com/wiki/Marvel_Database" -O ~/ingest/staging/marvel-database -r3 "+marvel.fandom.com/wiki/*" "-marvel.fandom.com/wiki/Special:*" "-marvel.fandom.com/wiki/User:*" "-marvel.fandom.com/wiki/Talk:*" --mirror
