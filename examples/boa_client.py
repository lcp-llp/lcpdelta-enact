"""
This file provides an example callback method for listening to accepted and on-table GB BOA updates.
The on_update method below is invoke for each boa push recieved, a user should change this to handle boa pushes as required for their use case.

#######
SET UP:
#######

Setup and run from the repository root (PowerShell):
    $env:LCPDELTA_ENACT_USERNAME = "<your username>"
    $env:LCPDELTA_ENACT_API_KEY = "<your public API key>"
    python examples/boa_client.py

For maintainers explicitly testing staging, set $env:ENACT_ENV = "dev" before
running. Clients should normally leave ENACT_ENV unset.

############
SUBSCRIPTION:
############

The listener runs until Ctrl+C. It logs subscription/connection lifecycle events
and warns if no enact heartbeat arrives for 30 seconds. Shutdown closes the
connection and waits for queued callbacks, subject to the helper's close timeout.

This feed starts with future changes, without an initial snapshot. Reconnects
restore future delivery; missed changes are not replayed. Source revisions can
skip or reset and cannot be used to prove that every update was received.

######
Data:
######

One subscription covers a rolling 24 hours from the current settlement period.

Each callback receives one BoaPush containing:
    date, period, revision: GB settlement date/period and source revision.
    accepted_bids, accepted_offers: complete changed rows to insert or replace.
    removed_accepted_bids, removed_accepted_offers: previous rows to remove.
    table_bids, table_offers: complete changed on-table rows to insert/replace.
    removed_table_bids, removed_table_offers: on-table rows to remove.

Rows that may be relevant for ingestion include:

------------------------------------------------
`deltaId` : This represents the unique id of the source row.
For accepted row its componenets include: {plantId}_{bodId}_{cadlFlag}_{soFlag}_{storFlag}_{terreFlag}_{offerPrice}_{bidPrice}.
For on-table row its componenets include: {plantId}_{bodId}.
This can be used to uniquely identify and match source rows across updates.

`plantId`, `bodId`, `isBid`, `isAccepted` : Plant/BOD identifiers and Boolean side/status flags.

`volume`, `bidPrice`, `offerPrice`, `cost` : price and volume identifiers.

`soFlag`, `storFlag`, `cadlFlag` : Boolean BOA classification flags.

`bidOnTableTypeEnum`, `fuelType` : Used if want to filter by fuel or turn on type.

`additionalBsadData` : BSAD public `plantId`, `partyName`, `fuelType`, or null, gives extra information if available for BSADs.

`acceptedTime` : Nullable source acceptance timestamp.
------------------------------------------------

If maintaining state, apply removals before changed rows, keyed by date, period, accepted/on-table collection and deltaId. 

Keep the callback quick; hand slow storage or processing work off to another worker.

See boa-api docs for further examples and explanation of the data structure.

#######
Example:
#######

Example below displays a basic callback method cleaning and preparing the push in a readable table.

It also demonstrates how to filter and display only the relevant rows based on the target date, period, and plant ID. 
This can be easily extended to include additional filtering, transformation, or storage logic as needed.

An accepted row is often pushed alongside two on table pushes, one adding the unwind volume to the opposite directions table 
and one replacing the volume on the same table with any remaining volume there may be.
"""

import asyncio
import logging
import os
from datetime import datetime, timezone

import pandas as pd

from lcp_delta.enact import BoaDPSHelper, BoaPush

# example for filter on period, or specific plant
TARGET_DATE = datetime(2026, 12, 1).date()
TARGET_PERIOD = 25
TARGET_PLANT_ID = "T_SUTB-1" 

# to only show changes in accepted rows, set the table collections to Falses
COLLECTIONS_TO_SHOW = {
    "removed_accepted_bids": True,
    "removed_accepted_offers": True,
    "removed_table_bids": True,
    "removed_table_offers": True,
    "accepted_bids": True,
    "accepted_offers": True,
    "table_bids": True,
    "table_offers": True,
}


def on_update(batch: BoaPush) -> None:
    """Display one batch for testing; replace this with your own raw-data handling.

    The table is only an example presentation. The batch contains cleaned
    public row dictionaries, ready for your own storage, alerts or processing.
    Keep callbacks quick; hand slow work off to another worker.
    """

    received_at = datetime.now(timezone.utc).isoformat(timespec="seconds")

    # to filter by date and period, uncomment the lines below
    # if batch.date != TARGET_DATE or batch.period != TARGET_PERIOD:
    #     return
    
    
    # Each collection contains changed rows only, not a complete snapshot.
    # If maintaining state, remove old deltaIds before inserting changed rows.
    table_rows = []

    # if only want accepted rows, remove the table collections from the loop below
    for collection, enabled in COLLECTIONS_TO_SHOW.items():
        if not enabled:
            continue

        for row in getattr(batch, collection):
            # to filter by plant ID, uncomment the lines below
            # if row.get("plantId") != TARGET_PLANT_ID:
            #     continue
            values = (
                collection,
                row.get("deltaId"),
                row.get("plantId"),
                row.get("bodId"),
                row.get("volume"),
                row.get("bidPrice"),
                row.get("offerPrice"),
                "Yes" if any(row.get(flag, False) for flag in ("soFlag", "storFlag", "cadlFlag")) else "No",
                row.get("acceptedTime"),
            )
            table_rows.append(["-" if value is None else str(value) for value in values])

    table = pd.DataFrame(
        table_rows,
        columns=["Collection", "Unique Id", "Plant Id", "Bod Id", "Volume", "Bid Price", "Offer Price", "Flagged", "Accepted Time"],
    )
    print(
        f"\nReceived at: {received_at} (local callback time)\n"
        f"Settlement date: {batch.date} | Period: {batch.period} | Revision: {batch.revision}\n"
        f"{table.to_string(index=False)}",
        flush=True,
    )


async def main() -> None:
    logging.basicConfig(level=logging.INFO)

    username = os.getenv("LCPDELTA_ENACT_USERNAME")
    key = os.getenv("LCPDELTA_ENACT_API_KEY")
    if not username or not key:
        raise RuntimeError("Set LCPDELTA_ENACT_USERNAME and LCPDELTA_ENACT_API_KEY before running this example")

    stream = BoaDPSHelper(
        username,
        key,
        # Replace this callback with your own raw-batch handling.
        callback=on_update,
        # Defer connecting until subscribing below; reconnect defaults to True.
        auto_connect=False,
        # Bound queued plus running callbacks; slow consumers apply backpressure.
        callback_queue_maxsize=1000,
        # Warn once when heartbeats are overdue, then log when they resume.
        heartbeat_timeout_seconds=30,
    )
    try:
        logging.getLogger(__name__).info("Connecting and subscribing to BOA updates...")
        await stream.async_subscribe_to_boa_updates()
        logging.getLogger(__name__).info("Listening for BOA changes. Press Ctrl+C to stop.")
        await asyncio.Event().wait()
    finally:
        # Always close, including if subscribing fails or Ctrl+C cancels main().
        await stream.async_close(wait_for_callbacks=True)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
