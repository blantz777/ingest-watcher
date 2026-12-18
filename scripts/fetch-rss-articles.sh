#!/bin/bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Brian Lantz

# Usage: fetch-rss-articles.sh <feed-url> <output-dir> [delay-seconds]
# For feeds whose items are only short summaries: reads the RSS feed and downloads the full page
# behind each item link, so the watcher ingests whole articles instead of blurbs. The feed itself
# is not staged.
#
# Each page is saved as <output-dir>/<url path with / -> ->.html (tracking query string dropped),
# e.g. news/2026/11/some-story/ -> news-2026-11-some-story.html. Pages already on disk are not
# fetched again, so a daily run only downloads the new items. Downloads are spaced by
# delay-seconds (default 3, InfoQ's robots.txt Crawl-delay) and only same-host links are followed.
#
# Like fetch-rss.sh, each page goes to a *.tmp file (ignored by the watcher) and is moved into place
# only if curl succeeded and returned something. A failed page is left missing and retried on the
# next run. last_run is written, and the exit status is 0, when the feed was read and no page
# failed -- or when some pages failed but at least one other is staged, so one bad link doesn't
# mark the whole source stale.
FEED=$1
OUTDIR=$2
DELAY=${3:-3}
SOURCE=$(basename "$OUTDIR")
mkdir -p "$OUTDIR" ~/ingest/status

HOST=$(echo "$FEED" | sed -E 's#^(https?://[^/]+).*#\1#')
# The feed's own host may differ from the site's (feed.infoq.com -> www.infoq.com); follow links to
# either the feed host's parent domain or the feed host itself.
DOMAIN=$(echo "$HOST" | sed -E 's#^https?://##; s#^(feed|feeds|rss)\.##')

FEED_TMP="$OUTDIR/.feed.$$.tmp"
trap 'rm -f "$FEED_TMP" "$OUTDIR"/*.$$.tmp' EXIT
if ! curl -sfL --max-time 120 "$FEED" > "$FEED_TMP" || [ ! -s "$FEED_TMP" ]; then
  echo "fetch-rss-articles: failed to fetch $FEED" >&2
  exit 1
fi

# One <link> per line inside each <item>; the channel's own <link> sits outside the items.
LINKS=$(sed -n '/<item>/,/<\/item>/s:.*<link>\(.*\)</link>.*:\1:p' "$FEED_TMP" \
  | sed -E 's/[?#].*$//' | grep -E "^https?://([^/]+\.)?${DOMAIN//./\\.}/" | awk '!seen[$0]++')
if [ -z "$LINKS" ]; then
  echo "fetch-rss-articles: no item links found in $FEED" >&2
  exit 1
fi

new=0; failed=0; first=1
while read -r url; do
  name=$(echo "$url" | sed -E 's#^https?://[^/]+/##; s#/+$##; s#/#-#g; s#[^A-Za-z0-9_-]#-#g')
  [ -n "$name" ] || continue
  out="$OUTDIR/$name.html"
  [ -s "$out" ] && continue
  [ $first -eq 1 ] || sleep "$DELAY"
  first=0
  tmp="$out.$$.tmp"
  if curl -sfL --max-time 120 "$url" > "$tmp" && [ -s "$tmp" ]; then
    mv "$tmp" "$out"
    new=$((new + 1))
  else
    echo "fetch-rss-articles: failed to fetch $url" >&2
    rm -f "$tmp"
    failed=$((failed + 1))
  fi
done <<< "$LINKS"

echo "fetch-rss-articles: $new new page(s), $failed failed, from $(echo "$LINKS" | wc -l | tr -d ' ') item(s)"
if [ $failed -gt 0 ] && ! ls "$OUTDIR"/*.html >/dev/null 2>&1; then
  exit 1
fi
date -u +"%Y-%m-%dT%H:%M:%SZ" > ~/ingest/status/${SOURCE}.last_run
