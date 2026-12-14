# Octopus second Telegram destination

The existing Octopus channel publisher scans once, selects one candidate, and
tracks one pending trade. It sends the same signal and final result to the live
channel and team channel. No second strategy or copy execution command is created.

Team channel: `-1006008791839` (override with `OCTOPUS_TEAM_CHANNEL_ID`).
Team publishing defaults to OFF. Existing live settings and Firebase paths remain
compatible. In the Telegram owner menu open Octopus → 📡 قناة الأخطبوط الثانية.
The owner can bind the channel, start/stop publishing, set its daily limit (0 is
unlimited), view status/results, and reset team statistics independently.

Direction and martingale rules remain shared with the existing Octopus publisher.
Each destination has its own enabled switch, quota and statistics. The engine can
publish to the team channel while the live channel is stopped or has hit its limit.
Only successful signal recipients receive the result, even if publishing is later
stopped or the configured channel changes. Recipients are stored with the pending
trade for restart recovery. Result retries skip successful destinations.

Deploy the changed main.py through the existing backend deployment process.
The production server and Telegram membership were not accessed or changed.
After deploying, start team publishing through its new admin menu.

Validation: 15 offline publisher tests and 10 scheduler/M1 warmup regression tests
passed; Python compilation and git diff whitespace validation passed.
