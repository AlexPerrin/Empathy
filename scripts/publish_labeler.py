"""Publish (or update) the labeler's service record: which labels it applies and what they mean.

Usage: LABELER_HANDLE=... LABELER_APP_PASSWORD=... uv run python scripts/publish_labeler.py
Run it as the labeler account, after linking that account to Ozone in the Ozone UI.
"""

import os

from atproto import Client, models

Defs = models.ComAtprotoLabelDefs
WITNESS = Defs.LabelValueDefinition(
    identifier="witness",  # must match autolabeler.py and score.py
    severity="alert",
    blurs="media",
    default_setting="warn",
    locales=[Defs.LabelValueDefinitionStrings(
        lang="en",
        name="Witness",
        description=(
            "First-hand documentation of violence, disaster or suffering, shared so that it is seen. "
            "Applied when the author asks for it on the Empathy pilot site, or when a reviewer agrees "
            "with a report. "
            "Labeled posts are kept out of Empathy's engagement ranking."),
    )],
)

client = Client()
client.login(os.environ["LABELER_HANDLE"], os.environ["LABELER_APP_PASSWORD"])
r = client.com.atproto.repo.put_record(models.ComAtprotoRepoPutRecord.Data(
    repo=client.me.did,
    collection=models.ids.AppBskyLabelerService,
    rkey="self",
    record=models.AppBskyLabelerService.Record(
        policies=models.AppBskyLabelerDefs.LabelerPolicies(
            label_values=[WITNESS.identifier], label_value_definitions=[WITNESS]),
        created_at=client.get_current_time_iso(),
    ),
))
print("published", r.uri)
