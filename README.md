# Picarto stream alerter

Can be used to get a Discord alert when someone I follow on Picarto goes live. Once they finish, I can check the same message to see how long they streamed for. Designed to be run on Railway so I can still get alerts with my computer turned off.

## My Railway setup

I use one always-on worker with the `Dockerfile` and `requirements.txt` in my repository. Leave the build and start commands as their defaults.

| Railway variable | What I use |
| --- | --- |
| `CHANNEL_NAME` | List of Picarto names, e.g. `NameOne,NameTwo`. |
| `DISCORD_WEBHOOK_URL` | Discord webhook for stream alerts. |
| `DASHBOARD_PASSWORD` | A unique password of at least 16 characters. Leave it blank only if you want alerts and history. |
| `PORT` | `8080` by default. I use the same port for my Railway domain (8080). |
| `DISPLAY_TIMEZONE` | `Australia/Sydney` by default. Can also be switched to UTC on the dashboard. |
| `CHECK_INTERVAL_SECONDS` | Check Picarto every `60` seconds by default. |
| `OFFLINE_CONFIRMATIONS` | Wait for `2` consecutive offline checks by default. A failed check doesn't count. |

To add another streamer, just put a comma and their name at the end of `CHANNEL_NAME`, then redeploy (e.g. "Streamer1,Streamer2").

## How to use the dashboard

Sign in through the Railway HTTPS link.
