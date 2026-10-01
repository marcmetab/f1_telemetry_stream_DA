# Add a "Live Telemetry" tab fed by the mimic stream

## Context
This is our Metabase data app on ClickHouse (tabs: Race Replay, Race Results, Driver Catalog,
Championship). On this branch, `mimic_stream.py` replays a loaded race into ClickHouse in real time,
re-timestamped to "now", so it behaves like a live telemetry feed (~4 samples/s per car).
Add a **Live Telemetry** tab that reads it. First study how the existing tabs are built (tab
component, how they query ClickHouse through Metabase, styling, team-colour handling) and follow
the same patterns. Don't add a new data-access path or put credentials in the frontend.

Query these ClickHouse views in database `f1`; don't rebuild the logic in the frontend:
- `f1.v_mimic_status` (0 or 1 row): `session_key, session_id, year, event_name, session_name,
  speed, status (streaming|finished|stopped), current_lap, total_laps, progress (0..1), rows_sent,
  started_at, updated_at, last_data_ts, seconds_since_data`
- `f1.v_mimic_leaderboard` (one row per driver): `position, driver_number, driver, driver_full, team,
  team_color (#hex), lap, speed, gear, rpm, throttle, brake, drs_open, x, y, last_update,
  seconds_since_update, session_key`
- `f1.v_mimic_recent` (last 2 minutes): `event_ts, driver_number, driver, team_color, lap, position,
  speed, gear, throttle, brake, x, y`
- `f1.v_mimic_throughput` (last 5 minutes): `second, rows`

## Requirements
1. **Status bar**: poll `v_mimic_status` every 2 s. Show a pulsing **LIVE** badge when
   `status = 'streaming'` and `seconds_since_data < 10`, otherwise "Stream idle" (or "Finished").
   Show event, "Lap X / Y", a progress bar, replay speed (e.g. "5x") and seconds since last data.
2. **Leaderboard**: poll `v_mimic_leaderboard` every 1 s while live. Columns: Pos | driver
   (team-colour bar + code) | Lap | Speed (km/h) | Gear | DRS badge. Animate row reordering
   (~300 ms) and avoid full re-render flashes.
3. **Track map**: plot `x, y` from `v_mimic_leaderboard` as dots in `team_color` with the driver code,
   updated every 1 s with a smooth transition. Draw the track outline once from the race's
   `f1.position_data` (one driver's fastest lap is enough), reusing whatever Race Replay already does.
4. **Speed trace**: line chart from `v_mimic_recent` for the selected drivers (default: top 3),
   X = `event_ts`, Y = `speed`, polled every 2 s.
5. **Stream health**: small sparkline of `v_mimic_throughput` (rows per second).
6. Pause all polling when the tab or page is hidden. Keep intervals in one config constant.
7. Turn off result caching for these questions so they don't look frozen.
8. Empty state when there's no stream: "No live stream. Run `python mimic_stream.py stream
   --session-id 2024215 --speed 5`".

## How to test
1. `python mimic_stream.py setup`, then `python mimic_stream.py list` to see which races can be streamed.
2. `python mimic_stream.py stream --session-id 2024215 --speed 5` (2024 São Paulo GP, 5x).
3. The tab should go LIVE within a couple of seconds, with cars moving on the map and the lap counter climbing.
4. Ctrl-C the script: within ~10 s the tab should show "Stream idle".
5. `python mimic_stream.py clear`: the tab should show the empty state.

Keep changes consistent with existing code style, and summarise what you changed when done.
