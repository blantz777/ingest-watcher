#!/bin/bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Brian Lantz

~/ingest/scripts/fetch-httrack.sh baeldung "https://www.baeldung.com/" -O ~/ingest/staging/baeldung -r2 +*.html --mirror --robots=0
