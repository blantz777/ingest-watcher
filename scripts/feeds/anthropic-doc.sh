#!/bin/bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Brian Lantz

~/ingest/scripts/fetch-httrack.sh anthropic-doc "https://docs.anthropic.com/" -O ~/ingest/staging/anthropic-doc -r3 +*.html -*.css -*.js -*.png --robots=0
