"""The constants of this repository's SpikeInterface helpers, in one place."""

# Only series above this rate are spike-sorted by the pipeline; the rest, such as LFP, are ignored.
RATE_THRESHOLD_HZ = 10_000

#: Where an NWB file keeps what an instrument recorded, as opposed to what was derived from it.
ACQUISITION_PREFIX = "acquisition/"

# The records made before #86 (December 2026) that gave another answer when every such record was
# checked again. Most were read from another file at the same path. Those in OUTDATED_FAILED failed on
# a SpikeInterface release that is now excluded. The sets say what was recorded, and a record is
# dropped only while it still says that. Once a run has replaced them all, remove these,
# `find_outdated_records` and the mention in `AGENTS.md`.
OUTDATED_QUALIFYING = frozenset(
    {
        "3e6b90c2-0cd4-4046-8bbb-321db95fa1ec",
        "6d9b6fcf-bfde-4651-8084-69dd690d9b71",
        "a2b94f91-6a75-43d8-b5db-21d89449f481",
        "c4a5165c-244b-49d3-b875-5531d08c96db",
    }
)
OUTDATED_NOT_QUALIFYING = frozenset(
    {
        "016b4d4d-8b25-417e-aca0-ccc85e08a1a3",
        "0686bdb8-0015-4bad-ae07-01916e1ea97d",
        "0a0fb99a-cdf3-41a1-bd3a-fedd253714a0",
        "0e46ea78-ca38-4011-a5e2-8384f2c8e6ea",
        "1402549d-4fe1-4e1a-9c89-876c1eebca9d",
        "1d243957-3baa-4ddd-aaa6-97bc247aedfa",
        "230175a6-4729-4210-a764-ebe759eb3557",
        "236cd052-4d34-4c27-8d4a-3d73fc6a1e60",
        "2b449d7b-ce34-4e46-bf79-fc379dd986de",
        "37f10093-7947-4249-9527-147f164c6b7e",
        "46081527-10b1-4d02-93cd-c625bc640f87",
        "47649dc0-c609-4d21-9fad-b0d9f07dc7c7",
        "47b4adc3-a035-407b-a663-04bd05b117d2",
        "4e8c8148-9420-4d02-9966-52c0c8f4ea67",
        "5514898e-5939-4a4e-b977-fb7d81c8fcda",
        "627283f8-39e3-4ce9-8b37-4426f8bfd668",
        "63becafb-33ff-44f8-b0d2-62a9be9e3a9f",
        "688f648e-1860-40de-b951-d552fce2c5de",
        "68aea212-281a-4add-8277-0c5704d429ca",
        "6dda51ae-abbb-4fee-b197-3982ce8f390c",
        "6ebda68b-61b4-4f5e-b86b-0f318964d939",
        "70029284-9870-45ca-82fe-d082567d9d24",
        "7026e158-b9a8-4f2b-b762-a7ded387b820",
        "73060d1e-f263-410e-a97a-ee7bdbf2552e",
        "74d0b9cb-63da-4791-b5c9-3b81bdae2446",
        "783905e9-c34f-466c-8fbd-1a1ccb8e6af8",
        "8f0cc66f-c852-438a-9f94-654f71563acb",
        "91263143-1988-4e04-ba74-3a8900a8036a",
        "985dfacf-1eda-450b-b939-f626e1a2fc79",
        "9a2b90ee-5d16-4deb-9d1c-3a3f3bdb41f4",
        "a0b2825b-26d1-4fc7-8773-40e89feec9ee",
        "a464b0ff-ad59-4db1-8921-b9525a1fe9ea",
        "b175197c-afe5-4eff-8daf-add254986562",
        "b82df13f-6f67-43f7-a2bb-98726d3bbd27",
        "c0eb74c2-5013-41a7-ae5a-6dec275f6724",
        "c13300db-bc4f-4982-95c0-dcf171644541",
        "d08f802a-fc1a-45aa-990b-9b6e13503bc3",
        "dbdd4b35-a1fd-4bd6-8115-8ec6a454651a",
        "eb71b98f-cf5e-4905-99d7-31ddd33901b0",
        "f8e418fa-b4a5-45a8-bd5e-d1dbc27ef436",
    }
)
OUTDATED_FAILED = frozenset(
    {
        "1bf90d6e-ed43-4fb5-9ea9-556177642fbf",
        "1c05c88b-5015-4b9e-9632-0f8c926c0d7e",
        "1c543a71-350c-4ba7-a4f5-0b9d98df996c",
        "1c741a55-f433-4c42-b3bd-c089b6d7d5ea",
    }
)
