#!/bin/bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Brian Lantz

~/ingest/scripts/fetch-httrack.sh spring-docs "https://docs.spring.io/spring-boot/docs/current/reference/html/" -O ~/ingest/staging/spring-docs -r2 +*.html --mirror --robots=0
