# RCT2MQTT

Reads measurement values from **RCT power storage systems** (e.g. Solax/Pylontech
based devices speaking the RCT TCP protocol on port 8899) and publishes them to an
**MQTT broker** — designed to run unattended from cron.

## Features

- **Pure Python standard library** — no pip packages, no virtualenv, no rctclient
- **Full RCT protocol implementation** — escaped frames with CRC16-CCITT checksums
- **Hard timeouts everywhere** — connect, read and publish can never hang forever
- **Single-instance lock** (`flock`) — overlapping cron runs exit quietly
- **Per-value error handling** — one failed reading never aborts the whole run
- **Failed values are not published** — no stale/empty MQTT payloads
- **Timestamped logs** — cron-friendly output for log files
- **Credentials via environment** — no secrets hardcoded in the source

## Published values

The script reads 23 example object IDs (battery SOC, PV voltages/power, AC power, battery
power/voltage/temperature, household load, grid power, daily/monthly energies) and
publishes each as a float to:

```
solar/<OBJECT_ID in hex>        e.g.  solar/959930BF
```

The object list is defined at the top of [`rct2mqtt.py`](rct2mqtt.py) and can be
extended freely. Find the full object list in RCT documentation.

## Requirements

- Python 3 (stdlib only)
- `mosquitto_pub` (from the `mosquitto-clients` package)
- Network access to the RCT device and the MQTT broker

## Installation

```bash
git clone https://github.com/<your-user>/rct2mqtt.git
cd rct2mqtt
cp rct2mqtt.env.example rct2mqtt.env
nano rct2mqtt.env       # fill in RCT_HOST, MQTT_HOST, MQTT_USER, MQTT_PASS
chmod +x rct2mqtt.py rct2mqtt.sh
./rct2mqtt.sh           # test run
```

## Configuration

All settings come from environment variables. `rct2mqtt.sh` automatically sources
`rct2mqtt.env` from its own directory if present.

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `RCT_HOST` | yes | — | IP/hostname of the RCT device |
| `RCT_PORT` | no | `8899` | RCT TCP port |
| `MQTT_HOST` | yes | — | IP/hostname of the MQTT broker |
| `MQTT_USER` | no | `mqtt` | MQTT username |
| `MQTT_PASS` | yes | — | MQTT password |
| `MQTT_TOPIC_PREFIX` | no | `solar` | Topic prefix for published values |

## Cron usage

Run every 5 minutes (the script has a hard 900 s backstop and a flock guard, so
overlapping runs are harmless):

```cron
*/5 * * * * /path/to/rct2mqtt/rct2mqtt.sh
```

`rct2mqtt.sh` appends all output to `rct2mqtt.log` next to the script.

## How it works

1. Connects to the RCT device (TCP 8899) with a 5 s timeout
2. Sends an escaped READ frame (`+` start token, `-` escape token, CRC16-CCITT)
3. Waits up to 5 s for a response frame, validates length, object ID and CRC
4. Decodes the 4-byte big-endian float payload
5. Publishes the value via `mosquitto_pub` (10 s timeout per publish)
6. Retries failed reads twice per object, then logs the error and continues

## Acknowledgements

Thanks to the [rctclient](https://github.com/wattson12/rctclient) project for
documenting and reverse-engineering the RCT TCP protocol that this script is
based on.

## License

[MIT](LICENSE)
