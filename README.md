# Picarto stream alerter

I use this to get a Discord alert when someone I follow on Picarto goes live. Once they finish, I can check the same message to see how long they streamed for. I run it on Railway so I can still get alerts with my computer turned off.

## My Railway setup

I use one always-on worker with the `Dockerfile` and `requirements.txt` in my repository. I leave the build and start commands at their defaults.

I attach a volume at `/data` for my stream history and keep my webhook and password in Railway Variables.

| Railway variable | What I use |
| --- | --- |
| `CHANNEL_NAME` | My list of Picarto names, e.g. `NameOne,NameTwo`. |
| `DISCORD_WEBHOOK_URL` | My Discord webhook for stream alerts. |
| `DASHBOARD_PASSWORD` | A unique password of at least 16 characters. I leave it blank if I only want alerts and history. |
| `PORT` | `8080` by default. I use the same port for my Railway domain. |
| `DISPLAY_TIMEZONE` | `Australia/Sydney` by default. I can also switch to UTC on the dashboard. |
| `CHECK_INTERVAL_SECONDS` | I check Picarto every `60` seconds by default. |
| `OFFLINE_CONFIRMATIONS` | I wait for `2` consecutive offline checks by default. A failed check doesn't count. |

To add another streamer, I just put a comma and their name at the end of `CHANNEL_NAME`, then redeploy.

## How I use the dashboard

I sign in through my Railway HTTPS link. I stay signed in for up to seven days or until the service restarts.

I check who's live at the top of the page. For past streams, I pick a streamer and a date range. Clicking a square on the chart shows me which streams started during that hour of the week.

I estimate start and end times from successful Picarto checks and only include finished streams in the totals. My history is read-only on the dashboard.

## Updating my setup

I keep my existing Railway service, domain and volume. My history stays in `/data/streams.sqlite3`.

I commit `Dockerfile`, `Pictariostreamalerter2.py`, `history.py` and `services.py` together in the root of my GitHub repository. Once I see `Dashboard ready on port` in the Railway logs, I sign back in and check my history.

I no longer need `REPORT_WEBHOOK_URL`, `workbook.py` or `template.xlsx`. If I remove an old spreadsheet from GitHub, a copy can still exist in my commit history.

## Testing on my computer

I use Python 3.12 with the packages in `requirements.txt`. After setting my channel names and webhook locally, I can check my settings and database without contacting Picarto or Discord.

```bash
python Pictariostreamalerter2.py --check
```

I run the tests with simulated replies and temporary databases.

```bash
python -m unittest discover -s tests -v
```
