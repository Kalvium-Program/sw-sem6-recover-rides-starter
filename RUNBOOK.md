# Runbook: the nightly ride pipeline failed

Use this when the `daily_rides` DAG run is red in the morning.

## Step 1: Find the first failed task

Look at the run. Ignore tasks marked `upstream_failed`: they did not run. Find the **first** task marked `failed`, and open its log.

## Step 2: Read the error in the log

Find the last error line in the log.

## Step 3: Fix it

<!-- TODO Task 3: this step is unclear. Rewrite it as two cases, one per error type,
     saying what to do in each and when to rerun. -->
Rerun the DAG.

## Step 4: Prove nothing was duplicated

Run `python recover.py`. The trusted report must have one row per `ride_date` (`duplicates: none`) and the expected number of rows.
