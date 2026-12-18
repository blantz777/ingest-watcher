#!/bin/bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Brian Lantz

~/ingest/scripts/fetch-httrack.sh qdrant-doc "https://qdrant.tech/documentation/" -O ~/ingest/staging/qdrant-doc -r2 +*.html -*.css -*.js -*.png --robots=0
