#!/bin/bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Brian Lantz

~/ingest/scripts/fetch-httrack.sh langchain4j-docs "https://docs.langchain4j.dev/" -O ~/ingest/staging/langchain4j-docs -r3 +*.html --mirror
