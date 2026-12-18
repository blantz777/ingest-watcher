#!/bin/bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Brian Lantz

# Memory Alpha from its "Current pages" database dump (replaces the HTTrack crawl, which Fandom
# now answers with 403s). See ../fetch-wikidump.sh.
~/ingest/scripts/fetch-wikidump.sh memory-alpha "https://s3.amazonaws.com/wikia_xml_dumps/e/en/enmemoryalpha_pages_current.xml.7z"
