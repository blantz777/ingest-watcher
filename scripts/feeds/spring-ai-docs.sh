#!/bin/bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Brian Lantz

~/ingest/scripts/fetch-httrack.sh spring-ai-docs "https://docs.spring.io/spring-ai/reference/" -O ~/ingest/staging/spring-ai-docs -r2 +*.html -*.css -*.js -*.png --robots=0
