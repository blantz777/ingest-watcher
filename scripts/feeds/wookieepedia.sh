#!/bin/bash
~/ingest/scripts/fetch-httrack.sh wookieepedia "https://starwars.fandom.com/wiki/Main_Page" -O ~/ingest/staging/wookieepedia -r3 "+starwars.fandom.com/wiki/*" "-starwars.fandom.com/wiki/Special:*" --mirror
