#!/bin/bash
~/ingest/scripts/fetch-httrack.sh memory-alpha "https://memory-alpha.fandom.com/wiki/Main_Page" -O ~/ingest/staging/memory-alpha -r3 "+memory-alpha.fandom.com/wiki/*" "-memory-alpha.fandom.com/wiki/Special:*" "-memory-alpha.fandom.com/wiki/User:*" "-memory-alpha.fandom.com/wiki/Talk:*" --mirror
