# Copyright (c) 2026 Vladimir Kozlov <vkozloff@gmail.com>
# SPDX-License-Identifier: MIT

"""The CSV Logger component."""

import logging

import voluptuous as vol

from homeassistant.config_entries import SOURCE_IMPORT, ConfigEntry
from homeassistant.const import EVENT_HOMEASSISTANT_STOP
from homeassistant.core import HomeAssistant, ServiceCall
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.service import async_register_admin_service
from homeassistant.helpers.storage import Store
from homeassistant.helpers.typing import ConfigType

from .columns import InvalidColumns, validate_columns
from .const import (
    DOMAIN,
    CONF_TIME_INTERVAL,
    CONF_TABLES,
    CONF_FILE_PATH,
    CONF_FILE_PATTERN,
    CONF_COLUMNS,
    CONFIG_ENTRY_VERSION,
)

from .gateway import create_csvlogger_gateway
from .helpers import entry_unique_id, normalize_file_path


COLUMN_SCHEMA = vol.Schema(
    {
        vol.Required('name'): cv.string,
        vol.Required('template'): cv.string,
    }
)

TABLE_SCHEMA = vol.Schema(
    {
        vol.Required(CONF_FILE_PATH): cv.string,
        vol.Required(CONF_FILE_PATTERN): cv.string,
        vol.Optional(CONF_COLUMNS, default=[]): vol.All(cv.ensure_list,
                                                        [COLUMN_SCHEMA]),
    }
)

CSVLOGGER_CONFIG_SCHEMA = vol.Schema(
    {
        vol.Optional(CONF_TIME_INTERVAL, default=60): vol.All(
            cv.positive_int, vol.Range(min=1)
        ),
        vol.Optional(CONF_TABLES, default=[]): vol.All(cv.ensure_list,
                                                       [TABLE_SCHEMA]),
    }
)

CONFIG_SCHEMA = vol.Schema(
    {vol.Optional(DOMAIN): CSVLOGGER_CONFIG_SCHEMA},
    extra=vol.ALLOW_EXTRA,
)


_LOGGER = logging.getLogger(__name__)
_LOGGER.setLevel(logging.DEBUG)

YAML_IMPORT_STORAGE_VERSION = 1
YAML_IMPORT_STORAGE_KEY = f"{DOMAIN}.yaml_import"


def _yaml_import_store(hass: HomeAssistant) -> Store:
    return Store(hass, YAML_IMPORT_STORAGE_VERSION, YAML_IMPORT_STORAGE_KEY)


async def _async_yaml_imported(hass: HomeAssistant) -> bool:
    """Return whether the YAML configuration was already imported once."""
    return bool(await _yaml_import_store(hass).async_load())


async def _async_mark_yaml_imported(hass: HomeAssistant) -> None:
    """Record that the YAML configuration has been handled."""
    await _yaml_import_store(hass).async_save({"imported": True})


async def async_setup(hass: HomeAssistant, config: ConfigType) -> bool:
    """Set up the integration."""
    if DOMAIN in config and not await _async_yaml_imported(hass):
        await _async_mark_yaml_imported(hass)
        if not hass.config_entries.async_entries(DOMAIN):
            domain_config = config[DOMAIN]
            for table in domain_config[CONF_TABLES]:
                hass.async_create_task(
                    hass.config_entries.flow.async_init(
                        DOMAIN,
                        context={"source": SOURCE_IMPORT},
                        data={
                            CONF_TIME_INTERVAL: domain_config[CONF_TIME_INTERVAL],
                            CONF_FILE_PATH: table[CONF_FILE_PATH],
                            CONF_FILE_PATTERN: table[CONF_FILE_PATTERN],
                            CONF_COLUMNS: table[CONF_COLUMNS],
                        },
                    )
                )

    async def handle_flush(_call: ServiceCall) -> None:
        _LOGGER.debug("Flush requested in service context %s", _call.context.id)
        await async_flush(hass)

    async_register_admin_service(hass, DOMAIN, "flush", handle_flush)

    return True


async def async_migrate_entry(
    hass: HomeAssistant, config_entry: ConfigEntry
) -> bool:
    """Migrate a single-table config entry from the old multi-table format."""
    if config_entry.version > CONFIG_ENTRY_VERSION:
        _LOGGER.error(
            "Cannot downgrade CSV Logger entry %s from version %s",
            config_entry.entry_id,
            config_entry.version,
        )
        return False

    if config_entry.version == CONFIG_ENTRY_VERSION:
        return True

    if CONF_TABLES not in config_entry.data:
        hass.config_entries.async_update_entry(
            config_entry, version=CONFIG_ENTRY_VERSION
        )
        return True

    time_interval = config_entry.data.get(CONF_TIME_INTERVAL, 60)
    if (
        isinstance(time_interval, bool)
        or not isinstance(time_interval, int)
        or time_interval < 1
    ):
        time_interval = 60

    prepared: list[tuple[str, dict]] = []
    seen_unique_ids: set[str] = set()
    for table in config_entry.data.get(CONF_TABLES) or []:
        if not isinstance(table, dict):
            continue
        file_path = normalize_file_path(str(table.get(CONF_FILE_PATH, "")))
        file_pattern = str(table.get(CONF_FILE_PATTERN, "")).strip()
        try:
            columns = validate_columns(table.get(CONF_COLUMNS))
        except InvalidColumns:
            columns = None
        if not file_path or not file_pattern or columns is None:
            _LOGGER.warning(
                "Dropping invalid CSV Logger table while migrating entry %s: %s",
                config_entry.entry_id,
                table,
            )
            continue
        unique_id = entry_unique_id(file_path, file_pattern)
        if unique_id in seen_unique_ids:
            _LOGGER.warning(
                "Dropping duplicate CSV Logger table while migrating entry %s: %s",
                config_entry.entry_id,
                unique_id,
            )
            continue
        seen_unique_ids.add(unique_id)
        prepared.append(
            (
                unique_id,
                {
                    CONF_TIME_INTERVAL: time_interval,
                    CONF_FILE_PATH: file_path,
                    CONF_FILE_PATTERN: file_pattern,
                    CONF_COLUMNS: columns,
                },
            )
        )

    adopted: tuple[str, dict] | None = None
    remaining: list[dict] = []
    for unique_id, data in prepared:
        existing = hass.config_entries.async_entry_for_domain_unique_id(
            DOMAIN, unique_id
        )
        if existing is not None and existing.entry_id != config_entry.entry_id:
            _LOGGER.warning(
                "Skipping CSV Logger table %s; an entry already exists",
                unique_id,
            )
            continue
        if adopted is None:
            adopted = (unique_id, data)
        else:
            remaining.append(data)

    if adopted is None:
        hass.config_entries.async_update_entry(
            config_entry,
            data={CONF_TIME_INTERVAL: time_interval},
            version=CONFIG_ENTRY_VERSION,
        )
        return True

    unique_id, data = adopted
    hass.config_entries.async_update_entry(
        config_entry,
        unique_id=unique_id,
        title=data[CONF_FILE_PATTERN],
        data=data,
        version=CONFIG_ENTRY_VERSION,
    )

    for data in remaining:
        hass.async_create_task(
            hass.config_entries.flow.async_init(
                DOMAIN,
                context={"source": SOURCE_IMPORT},
                data=data,
            )
        )

    return True


async def async_flush(hass: HomeAssistant) -> None:
    """Flush open CSV files for every loaded logger."""
    for gateway in list(hass.data.get(DOMAIN, {}).values()):
        await gateway.async_flush()


async def async_setup_entry(
    hass: HomeAssistant, config_entry: ConfigEntry
) -> bool:
    """Set up the CSV Logger component."""
    hass.data.setdefault(DOMAIN, {})

    if (
        CONF_FILE_PATH not in config_entry.data
        or CONF_FILE_PATTERN not in config_entry.data
    ):
        _LOGGER.warning(
            "CSV Logger entry %s has no configured table; skipping setup",
            config_entry.entry_id,
        )
        return True

    _LOGGER.debug("Before create_csvlogger_gateway")

    gateway = create_csvlogger_gateway(config_entry, hass)

    _LOGGER.debug("After create_csvlogger_gateway")

    if not gateway:
        return False

    hass.data[DOMAIN][config_entry.entry_id] = gateway
    config_entry.async_on_unload(
        config_entry.add_update_listener(async_update_listener)
    )

    await gateway.async_added_to_hass()

    config_entry.async_on_unload(
        hass.bus.async_listen_once(
            EVENT_HOMEASSISTANT_STOP,
            gateway.stop_processing,
        )
    )

    return True


async def async_update_listener(
    hass: HomeAssistant, config_entry: ConfigEntry
) -> None:
    """Reload the integration after its configuration changes."""
    await hass.config_entries.async_reload(config_entry.entry_id)


async def async_unload_entry(
    hass: HomeAssistant, config_entry: ConfigEntry
) -> bool:
    """Unload the CSV Logger component."""
    gateway = hass.data.get(DOMAIN, {}).pop(config_entry.entry_id, None)
    if gateway is not None:
        await gateway.async_shutdown()

    return True
