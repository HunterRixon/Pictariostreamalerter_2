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

## How to use the dashboard

Sign in through the Railway HTTPS link.
