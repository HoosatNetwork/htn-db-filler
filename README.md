# Hoosat Network Database Filler

The **Hoosat Network Database Filler** is a tool designed to transfer data from the HTN blockchain to a PostgreSQL database. This tool has been heavily modified from the original code by IAm3R, with enhancements to support batch processing, which helps prevent the database filler from crashing when processing large transaction blocks.

## Optional Environment Variables

The following environment variables can be set to customize the behavior of the database filler:

1. **Enable Transaction Batch Processing:**
   To prevent database overload during large transactions, you can enable batch processing:
   ```
   BATCH_PROCESSING=true
   ```
   It is off when the variable is not set; the Docker image sets it. Only with batch
   processing does the filler, after a run that was ended between storing transactions and
   writing their address mapping, find those transactions at the next start and map them.

2. **Set the Starting Point for Processing:**
   If you need to start processing from a specific block, specify the hash of the block:
   ```
   START_HASH=HASHVALUE
   ```
   Without it the filler goes on from the start point it saved. A database without one starts at
   the node's tip. A new, empty database whose balances are seeded from the node (see below; not
   with `SEED_BALANCES_FROM_UTXO_SET=false` or `FIND_START_BLOCK=true`) starts at the node's pruning
   point instead, some hours before the tip.

   **Note:** The HTN Database Filler is one of the first tools capable of crawling the blockchain from genesis (the first block) and storing it in the database in the Kaspaverse.

3. **Enable Balance Processing:**
   Enable this option if you wish to process account balances:
   ```
   BALANCE_ENABLED=true
   ```

4. **Update Balances on Boot:**
   If you want the filler to update the account balances from the database when it starts, enable this option:
   ```
   UPDATE_BALANCE_ON_BOOT=true
   ```

5. **Increase Balance RPC Timeout:**
   If balance lookups need more time, override the default timeout of 180 seconds:
   ```
   BALANCE_RPC_TIMEOUT_SECONDS=180
   ```

6. **Control Balance Retry Backoff:**
   Failed balance lookups use exponential backoff and stop after a maximum retry count:
   ```
   BALANCE_RETRY_BASE_DELAY_SECONDS=1
   BALANCE_RETRY_MAX_DELAY_SECONDS=60
   BALANCE_RETRY_MAX_ATTEMPTS=5
   ```

7. **Address Labels:**
   The filler copies the shared list of address labels (`tags/address-tags.csv` in
   [htn-explorer](https://github.com/HoosatNetwork/htn-explorer/tree/main/tags)) into the
   `address_tags` table at start and then once an hour, so the explorer's Addresses page
   shows them. A list that cannot be fetched or does not pass the check leaves the table
   as it is. Set another address or interval, or an empty address to turn it off:
   ```
   ADDRESS_TAGS_URL=https://raw.githubusercontent.com/HoosatNetwork/htn-explorer/main/tags/address-tags.csv
   ADDRESS_TAGS_REFRESH_SECONDS=3600
   ```
   Set `ADDRESS_TAGS_URL=` (empty) in two cases:
   - Another job already writes `address_tags` on this explorer (for example an own script
     run by a timer). The filler replaces the whole table with the list, so there must be
     only one writer.
   - The explorer is not on mainnet. The check accepts `hoosat:` addresses only, so a list
     for another network never passes and the table stays as it is.

8. **Balances of 24 Hours Ago:**
   The filler keeps the `balances_yesterday` table equal to the balances of 24 hours ago.
   htn-rest-server reads that table for the 24H CHANGE column of the explorer's Addresses page.
   Once an hour, at the full hour (UTC), the filler writes the addresses whose balance has
   changed during the hour to `balance_changes`, and moves the changes that are 24 hours old
   from there into `balances_yesterday`. The table is therefore 24 to 25 hours behind at any
   time of day, and a round touches only the few addresses that were used.
   On a database where the table is empty the first round copies all balances, once they have
   been seeded from the node (see below; or as soon as there are balances when the seeding is
   turned off or not done a day after the start). The column then shows the change since that
   moment until a day has passed. A round waits while the newest block in the database is
   more than 10 minutes old, so after a pause it runs when the filler has caught up.
   ```
   BALANCES_YESTERDAY_COPY=true
   ```
   - Not set: the filler fills the table, unless it already has rows when the filler first has
     balances and has never filled it itself. Then another job fills it (for example a cron job
     with `scripts/snapshot_balances_yesterday.sh` of htn-rest-server); the filler logs that
     once and leaves the table alone. An empty table is taken over, so do not install such a
     job next to a filler that fills it: there must be only one writer. To keep an own job, set
     `false`.
   - `true`: the filler always fills the table. Remove the other job first. The rows that are
     there stay as the starting point and are 24 hours behind a day later. A database restored
     from a dump of an explorer that filled the table with its own job has rows but no record
     of the filler's rounds (the row `balances_yesterday_copied` in `vars`), so it needs `true`
     as well.
   - `false`: the filler never fills the table.

## Modifications & Improvements

The following key modifications have been made to improve the functionality and efficiency of the database filler:

1. **Improved Large Transaction Handling:** Enhanced handling of large transactions to prevent failures during processing.
2. **Batch Processing of Transactions:** Introduced batch processing to handle multiple transactions more efficiently.
3. **Customizable Starting Point:** Added the ability to specify a block's hash as the starting point for processing.
4. **Balance Processing Support:** Added functionality for processing account balances and updating them when needed.

With these improvements, the Hoosat Network Database Filler provides a more robust and flexible solution for managing blockchain data in a PostgreSQL environment.

## Balances of Addresses Without a Transaction in the Database

With `BALANCE_ENABLED=true` the filler asks its node once per database for the list of all unspent
outputs and adds a balance for every address that holds coins but has no row yet (addresses whose
coins have not moved since before the first block in the database). No RPC call returns that list,
so it is fetched from the node's P2P port, by default the host of `HTND_HOSTS_1` with the port after
the RPC port. If the node does not send the list (the port cannot be reached, or the node is busy
right after its pruning point has moved) the filler logs a warning, runs normally and asks again
every `BALANCE_SEED_RETRY_SECONDS`.

The list is the node's UTXO set at its pruning point, which is some hours behind the tip. An address
that was first paid after the pruning point is not in it, and the filler only knows such an address
if the database holds the blocks since then. So the list is fetched once the database reaches back
to the node's pruning point and the filler is at the tip, and the addresses paid in the stored
transactions since the pruning point are looked up with it. A database that starts at the tip gets
there 8 to 12 hours after its first start on mainnet; until then the balances of addresses without
a transaction in the database are missing. A database that was marked as done before it reached
back to its list (by a version that did not wait) is seeded once more.

Balance processing is off unless `BALANCE_ENABLED=true` is set, and without it this does not run.
The filler's host must be able to reach the node's P2P port (42421 on mainnet), which is not the
case when only the RPC port is open between them. The fetch takes some minutes (about six on mainnet
in December 2026); reading the balances of the missing addresses goes through the normal balance
queue and can take some tens of minutes. Only after that is the database marked as done, so a
restart before it fetches the list again.
```
HTND_P2P_ADDRESS=127.0.0.1:42421
SEED_BALANCES_FROM_UTXO_SET=false
BALANCE_SEED_RETRY_SECONDS=600
```
