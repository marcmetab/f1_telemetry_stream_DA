# Add a "Championship" tab: driver + constructor standings, with a live mode

## Context
This is our Metabase data app on ClickHouse. It already has the tabs **Race Replay**, **Race Results**
and **Driver Catalog**. Add a fourth tab, **Championship**, next to them. First study how the existing
tabs are built (routing/tab component, how they query ClickHouse, e.g. Metabase API/embedding SDK
questions or a data layer, styling, team-colour handling) and follow the same patterns. Don't add a
new data-access path or put credentials in the frontend.

All the SQL already exists as ClickHouse views in database `f1`. Query the views; don't rebuild the
logic in the frontend.

### Season standings (2024, 2025, and any future seasons that get loaded)
- `f1.v_driver_standings`: `year, position, driver (VER), driver_number, driver_full, team,
  team_color (#hex), teams (Array: every team that season), points, wins, podiums, sprint_wins,
  races, last_round`
- `f1.v_constructor_standings`: `year, position, team, team_color, drivers (Array), points, wins,
  podiums, last_round`
- `f1.v_driver_standings_by_round`: `year, round, event_name, driver, team, team_color,
  round_points, points (cumulative), position`, for a points-progression chart

### Live standings (current session only, updated while a stream is running)
- `f1.v_live_driver_standings`: `position, position_before, positions_gained, driver,
  driver_number, driver_full, team, team_color, points_before, live_points, points, live_position,
  wins, last_update, live_session_key, event_name, session_type (Race|Sprint),
  status (live|finished), laps_completed, total_laps`
- `f1.v_live_constructor_standings`: `position, position_before, positions_gained, team,
  team_color, drivers, points_before, live_points, points, wins, last_update`
- These return no rows if no live session has ever been streamed.

## Requirements

### 1. Season mode (default)
- Season selector populated from `SELECT DISTINCT year FROM f1.v_driver_standings ORDER BY year
  DESC`; default to the latest year.
- Two standings tables side by side on desktop, stacked on mobile:
  - **Drivers**: Pos | driver (team-colour bar + code + full name) | Team | Wins | Podiums | Points.
    If `length(teams) > 1`, show all teams (e.g. "Racing Bulls → Red Bull Racing").
  - **Constructors**: Pos | team (team-colour bar) | Drivers | Wins | Podiums | Points.
- Highlight the champion row (P1) in each table.
- Below the tables: a **points progression** line chart from `v_driver_standings_by_round` for the
  selected year. X = round (label with `event_name` on hover), Y = cumulative points, one line per
  driver in `team_color`. Default to the top 5 drivers, with a way to toggle others.

### 2. Live mode
- Poll `SELECT status, event_name, session_type, laps_completed, total_laps, max(last_update)
  FROM f1.v_live_driver_standings GROUP BY ALL` every 5 s while the tab is open (pause polling
  when the tab/page is hidden).
- Live mode is active when `status = 'live'` and `last_update` is within the last 10 minutes.
  Otherwise show season mode as normal.
- When live mode is active:
  - Show a pulsing **LIVE** badge, `event_name`, session type, and "Lap X / Y" if `total_laps > 0`.
  - Add a season toggle "Live / Final" so users can still view final standings of past seasons.
  - Swap both tables to the live views and poll them every 5 s. Extra columns: **Now** (current
    race position `live_position`), **+Pts** (`live_points`, green), **Points** (`points`), and a
    movement arrow from `positions_gained` (▲ green, ▼ red, – grey).
  - Animate row reordering when positions change (FLIP / layout animation, ~300 ms). No full
    re-render flash.
  - Label the tables "Provisional". Add a footnote: "Live points are projected from current race
    positions and exclude penalties; official standings update once results are loaded."
- When `status = 'finished'`, keep showing the live tables with a "Session finished: provisional
  until official results are loaded" banner, and stop the fast polling (poll every 60 s).

### 3. General
- Loading skeletons, empty and error states, consistent with the other tabs.
- All queries parameterised (year) through the app's existing query mechanism.
- Keep the polling interval in one config constant.
- No hardcoded team colours: always use `team_color` from the data (fall back to neutral grey if
  empty).

## How to test
1. Season mode: select 2024. The top 3 should be VER 437, NOR 374, LEC 356; constructors McLaren
   666, Ferrari 652, Red Bull Racing 589. For 2025: NOR 423, VER 421, PIA 410; McLaren 833.
2. Live mode: in a terminal run
   `python live_standings.py replay --session-id 2024215 --speed 30`
   This replays the 2024 São Paulo GP (Verstappen from 17th to the win) into the live tables at
   about 3 s per lap. The tab should switch to LIVE, reorder rows as positions change, and end on
   VER 392 / NOR 331 with a "Session finished" banner.
3. Run `python live_standings.py clear` and confirm the tab returns to season mode.

Keep changes consistent with existing code style, and summarise what you changed when done.
