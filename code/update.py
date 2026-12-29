"""Assess which sessions the AIND ephys pipeline can actually process.

The candidates come from `qualifying-lfp-content-ids`, narrowed to the files
`content-id-to-valid-nwb-file` has confirmed open and pass the NWB Inspector, so nothing here
repeats that work. What remains is this cache's own question, asked of each session's
ElectricalSeries through SpikeInterface.

Everything shared with the other caches -- the argument parsing, the logging, the batch cap, the
stage-routed error logs, the output paths, and testing mode -- comes from `dandi_cache_utils`,
which the runtime image carries.
"""

import functools

import _globals
import _local_utils
import dandi_cache_utils
import spikeinterface

#: The side output: which of the `false` entries are false because the assessment failed, rather
#: than because the session does not qualify.
ERROR_IDS = "error_ids.jsonl"

# Reading a session through SpikeInterface has a log of its own, so a week of its failures is
# triageable apart from anything unexpected.
STAGES = {
    "validating SpikeInterface metadata": "spikeinterface_errors.txt",
}

# A series must run for longer than this, in seconds, for the pipeline to process it.
MINIMUM_DURATION_SECONDS = 120

# The slowest session assessed so far took about four minutes, so this only stops a read that has
# stalled, well inside the batch's own time limit.
ASSESSMENT_TIMEOUT_SECONDS = 30 * 60


def content_url(*, content_id: str, path: str) -> str:
    """The public URL of the content a content ID names, for a streaming reader.

    Not looked up by path through the DANDI API. The API finds a path in the Dandiset's most recent
    published version, while upstream lists a path from whichever version holds it, often only the
    draft, so an asset added since the last publication was not found. A path can also hold other
    content in another version. The content ID names exactly the bytes this cache answers for.

    The path only says whether the content is an HDF5 blob or a Zarr store.
    """
    if dandi_cache_utils.nwb.is_zarr_path(path):
        url = dandi_cache_utils.s3.zarr_url(content_id)
    else:
        url = dandi_cache_utils.s3.blob_url(content_id)
    return url


def lasts_long_enough(recording, /) -> bool:
    """Whether the series runs for longer than the pipeline needs to work with."""
    return recording.get_total_duration() > MINIMUM_DURATION_SECONDS


def survives_channel_aggregation(recording, /) -> bool:
    """Whether the pipeline's split-then-aggregate step would work on this series.

    Mimics the pipeline as closely as possible. job_dispatch (aind-ephys-job-dispatch) splits a
    recording with `recording.split_by("group")` when it has more than one channel group, and
    nwb_ecephys (aind-ecephys-nwb) then recombines those per-group recordings with
    `spikeinterface.aggregate_channels`. That recombination raises "Locations are not unique!" when
    the per-group "location" properties collide -- exactly the failure this predicts
    (channelsaggregationrecording.py). Reproducing the same split-then-aggregate here excludes any
    session that would crash nwb_ecephys. Every exception counts, because any aggregation failure
    (not just the location assertion) would equally break the pipeline.
    """
    if len(set(recording.get_channel_groups())) <= 1:
        return True

    recording_groups = list(recording.split_by(property="group").values())
    try:
        spikeinterface.aggregate_channels(recording_groups)
    except Exception:
        return False
    return True


def pipeline_can_process(recording, /) -> bool:
    """Whether the pipeline could process this series, which it must for every one it sorts.

    Ordered cheapest first, and the first that fails ends the check: the duration and the channel
    locations are metadata, and the aggregation builds recordings.
    """
    return (
        lasts_long_enough(recording)
        and _local_utils.has_channel_locations(recording)
        and survives_channel_aggregation(recording)
    )


def session_qualifies(url: str, /) -> bool:
    """Whether the AIND ephys pipeline could process every ElectricalSeries in one NWB file.

    Only ElectricalSeries in the acquisition submodule are assessed, and only those the pipeline
    would sort, which are the ones sampled above 10 kHz: lower-rate series (e.g. LFP) are ignored.
    The pipeline processes every such series, so a single one it could not process would make it
    fail. Each must last longer than 120 seconds, have no NaN channel locations, and survive the
    pipeline's split-then-aggregate step (the plain checks are in `_local_utils.py`).
    The file qualifies when at least one acquisition ElectricalSeries is sorted and every one that
    is can be processed.
    """
    any_sorted = False
    for recording in _local_utils.get_acquisition_recordings(url):
        # The other checks are the expensive ones, so the cheap sampling-rate metadata comes first
        # and skips every series the pipeline would not sort anyway.
        if not _local_utils.is_above_rate_threshold(recording):
            continue
        any_sorted = True

        if not pipeline_can_process(recording):
            return False

    return any_sorted


def is_assessable(*, location: dict | None, is_valid: bool | None) -> bool:
    """Whether a content ID can be assessed yet, rather than left for a later run.

    Takes what the two upstream caches answer for that content ID, or None where they have no
    answer. A content ID upstream has not yet resolved to a path, or not yet judged valid, is
    waiting on that cache rather than on this one.
    """
    return (
        location is not None
        and is_valid is True
        and dandi_cache_utils.nwb.is_nwb_path(dandi_cache_utils.api.split_location(location)[1])
    )


def assess_asset(*, content_id: str, path: str) -> bool:
    """Whether one asset's session qualifies, computed from nothing but its content ID and path.

    It reads no dataset and no upstream cache, so it can be called on its own to check a recorded
    value (see `AGENTS.md`). Whatever goes wrong while reading the asset is raised to the caller.
    """
    url = content_url(content_id=content_id, path=path)
    # In a child process, so each session's memory is returned when it ends instead of piling up
    # across the batch, and a session too large for the runner kills only its child.
    qualifies = dandi_cache_utils.run_isolated(
        session_qualifies, arguments=(url,), timeout_seconds=ASSESSMENT_TIMEOUT_SECONDS
    )
    return qualifies


def assess_candidate(content_id: str, item, /, *, usage_dandiset_paths: dict) -> bool:
    """Assess one candidate of the batch, naming its asset on `item` in case that fails."""
    dandiset_id, path = dandi_cache_utils.api.split_location(usage_dandiset_paths[content_id])
    # Reported with any failure, so an error log names the asset rather than only its content ID.
    item.context.update({"dandiset ID": dandiset_id, "path": path})
    item.context["URL"] = content_url(content_id=content_id, path=path)

    item.stage = "validating SpikeInterface metadata"
    return assess_asset(content_id=content_id, path=path)


def find_outdated_records(*, assessed: dict, error_ids: set) -> set:
    """The listed records that still say what was wrongly recorded."""
    qualifying = {content_id for content_id, qualifies in assessed.items() if qualifies}
    # A failure is recorded as `false` too, so one that fails this time must not count as not replaced.
    outdated = (
        (_globals.OUTDATED_QUALIFYING & qualifying)
        | (_globals.OUTDATED_NOT_QUALIFYING - qualifying - error_ids)
        | (_globals.OUTDATED_FAILED & error_ids)
    )
    return outdated


def main() -> None:
    dataset, arguments = dandi_cache_utils.open_dataset()
    qualifying_lfp = dataset.read_input("qualifying-lfp-content-ids")
    usage_dandiset_paths = dataset.read_input("content-id-to-usage-dandiset-path")
    validity = dataset.read_input("content-id-to-valid-nwb-file")

    assessed = dataset.read_output_lookup()
    error_ids = dataset.read_output_ids(ERROR_IDS)

    # A dropped record makes its content ID an ordinary candidate, so this run assesses it again.
    for content_id in find_outdated_records(assessed=assessed, error_ids=error_ids):
        assessed.pop(content_id, None)
        error_ids.discard(content_id)

    candidates = {content_id for content_id, qualifies in qualifying_lfp.items() if qualifies}

    # A file the upstream cache has already found invalid is disqualified without spending any
    # further work on it. That is not an error, just a session that does not qualify.
    for content_id in candidates - assessed.keys():
        if validity.get(content_id) is False:
            assessed[content_id] = False

    dandi_cache_utils.run_incremental_update(
        dataset,
        candidates=[
            content_id
            for content_id in candidates
            if is_assessable(location=usage_dandiset_paths.get(content_id), is_valid=validity.get(content_id))
        ],
        # The runner passes `item` only to a `process` with two positional parameters, so the lookup
        # is bound by keyword.
        process=functools.partial(assess_candidate, usage_dandiset_paths=usage_dandiset_paths),
        recorded=assessed,
        limit=dataset.limit(arguments.limit),
        # A session whose assessment failed is recorded as not qualifying, which is what the
        # pipeline would conclude too, and `error_ids` is what keeps the two kinds of `false`
        # apart. Retrying it would only fail the same way.
        on_failure=dandi_cache_utils.RECORD,
        failure_value=False,
        on_error=lambda content_id, _item: error_ids.add(content_id),
        on_write=lambda: dataset.write_output_ids(error_ids, ERROR_IDS),
        stages=STAGES,
        describe=lambda qualifies: "qualifies" if qualifies else "does not qualify",
        checkpoint_every=50,
    )


if __name__ == "__main__":
    main()
