"""Publish (or update) the feed records under the project account.

Usage: BSKY_HANDLE=... BSKY_APP_PASSWORD=... FEEDGEN_HOSTNAME=... uv run python scripts/publish_feed.py [feed ...]
With no names it publishes every feed. Use an app password (Settings -> Privacy and security -> App passwords), never the main password.
"""

import os
import sys

from atproto import Client, models

FEEDS = {  # rkey -> (display name <= 24 graphemes, description); rkeys must match feedgen.py FEEDS
    "following": ("Chronological following",
                  "Posts from people you follow, newest first. Control arm for the Empathy pilot."),
    "bridging": ("Bridging",
                 ("Posts appreciated across different communities, not just one. "
                  "Ranked by cross-cluster endorsement, not engagement. From the Empathy project.")),
    "pilot": ("Empathy Pilot",
              "For people taking part in the Empathy pilot. Anyone else sees the Bridging feed."),
}

names = sys.argv[1:] or list(FEEDS)
if unknown := set(names) - set(FEEDS):
    sys.exit(f"unknown feed: {', '.join(unknown)}")

client = Client()
client.login(os.environ["BSKY_HANDLE"], os.environ["BSKY_APP_PASSWORD"])
print("Publisher DID (set FEEDGEN_PUBLISHER_DID to this):", client.me.did)

for rkey in names:
    name, description = FEEDS[rkey]
    r = client.com.atproto.repo.put_record(models.ComAtprotoRepoPutRecord.Data(
        repo=client.me.did,
        collection=models.ids.AppBskyFeedGenerator,
        rkey=rkey,  # stable rkey: re-running updates instead of duplicating
        record=models.AppBskyFeedGenerator.Record(
            did=f"did:web:{os.environ['FEEDGEN_HOSTNAME']}",
            display_name=name,
            description=description,
            created_at=client.get_current_time_iso(),
        ),
    ))
    print("published", r.uri)
