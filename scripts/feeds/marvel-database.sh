#!/bin/bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Brian Lantz

# Marvel Database from its "Current pages" database dump (replaces the HTTrack crawl). See ../fetch-wikidump.sh.
~/ingest/scripts/fetch-wikidump.sh marvel-database "https://s3.amazonaws.com/wikia_xml_dumps/e/en/enmarveldatabase_pages_current.xml.7z"
