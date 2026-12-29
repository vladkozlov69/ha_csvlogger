# CSVLogger

CSVLogger periodically writes Home Assistant template values to CSV files.

## UI configuration

Add CSV Logger from Settings, and add one entry for each CSV file. Entries are created, edited, and deleted independently.

- Interval: sample interval in seconds. The default imported from YAML is `60`.
- Directory: folder where the CSV file is written.
- Filename pattern: `strftime` pattern for the file name.
- Columns: one column per line, formatted as `name | template`. The first `|` separates the column name from the Jinja template, so template filters are preserved.

```text
ts | {{ now().strftime('%Y-%m-%d %H:%M:%S') }}
sensor.rtlaqi_co2 | {{ states('sensor.kitchen_aqi_co2') }}
```

## YAML import

An existing `csvlogger:` block in `configuration.yaml` is imported once, the first time Home Assistant starts with this version. Each table becomes its own config entry, using the shared `time_interval`. If config entries already exist, the YAML block is left unused and does not overwrite UI changes.

The block can stay in `configuration.yaml` after import. Later edits to it are ignored, and entries edited or deleted in the UI are not re-imported. Remove it once the entries are present.

`time_interval` defaults to `60`. Each table has a `file_path`, `file_pattern`, and `columns`. Each column has a CSV `name` and a Jinja `template`.

Entries created by the previous single-entry format are migrated automatically: the first table stays on the existing entry and the remaining tables become separate entries.

## Services

- `csvlogger.flush` closes currently open CSV files for every loaded logger.

## Development

CSVLogger is maintained as a standalone repository and is included in the Home Assistant
configuration repository as a Git submodule. Use the shared development environment documented in
the main repository's `DEV_README`, then run:

```sh
.venv/bin/python -m pytest custom_components/csvlogger/tests
```

The integration's tests can also run from this repository's root with:

```sh
python -m pytest
```
