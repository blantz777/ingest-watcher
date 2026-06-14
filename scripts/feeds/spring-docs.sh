#!/bin/bash
~/ingest/scripts/fetch-httrack.sh spring-docs "https://docs.spring.io/spring-boot/docs/current/reference/html/" -O ~/ingest/staging/spring-docs -r2 +*.html --mirror --robots=0
