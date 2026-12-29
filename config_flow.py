# Copyright (c) 2026 Vladimir Kozlov <vkozloff@gmail.com>
# SPDX-License-Identifier: MIT

"""Config flow for CSV Logger."""

from typing import Any

import voluptuous as vol

from homeassistant import config_entries
from homeassistant.config_entries import ConfigEntry, ConfigFlowResult
from homeassistant.core import callback
from homeassistant.helpers import selector

from .columns import (
    InvalidColumns,
    columns_to_text,
    parse_columns,
    preserve_multiline_templates,
    validate_columns,
)
from .const import (
    CONF_COLUMNS,
    CONF_FILE_PATH,
    CONF_FILE_PATTERN,
    CONF_TIME_INTERVAL,
    CONFIG_ENTRY_VERSION,
    DOMAIN,
)
from .helpers import entry_unique_id, normalize_file_path


def _interval(value: Any) -> int:
    """Return a whole number of seconds, rejecting fractional values."""
    if isinstance(value, bool) or isinstance(value, str):
        raise vol.Invalid("invalid interval")
    if isinstance(value, float) and not value.is_integer():
        raise vol.Invalid("invalid interval")
    try:
        interval = int(value)
    except (TypeError, ValueError) as err:
        raise vol.Invalid("invalid interval") from err
    if interval < 1:
        raise vol.Invalid("invalid interval")
    return interval


def _required(key: str, default: Any = vol.UNDEFINED) -> vol.Required:
    if default is vol.UNDEFINED:
        return vol.Required(key)
    return vol.Required(key, default=default)


def form_schema(defaults: dict[str, Any] | None = None) -> vol.Schema:
    """Return the shared schema for creating and editing a logger."""
    defaults = defaults or {}
    interval_default = defaults.get(CONF_TIME_INTERVAL, 60)
    return vol.Schema(
        {
            _required(CONF_TIME_INTERVAL, interval_default): selector.NumberSelector(
                selector.NumberSelectorConfig(
                    min=1,
                    step=1,
                    mode=selector.NumberSelectorMode.BOX,
                )
            ),
            _required(
                CONF_FILE_PATH, defaults.get(CONF_FILE_PATH, vol.UNDEFINED)
            ): selector.TextSelector(),
            _required(
                CONF_FILE_PATTERN, defaults.get(CONF_FILE_PATTERN, vol.UNDEFINED)
            ): selector.TextSelector(),
            _required(
                CONF_COLUMNS, defaults.get(CONF_COLUMNS, vol.UNDEFINED)
            ): selector.TextSelector(
                selector.TextSelectorConfig(multiline=True)
            ),
        }
    )


def validate_form_input(
    user_input: dict[str, Any],
) -> tuple[dict[str, Any] | None, dict[str, str]]:
    """Validate submitted form values and return entry data or field errors."""
    errors: dict[str, str] = {}

    try:
        interval = _interval(user_input.get(CONF_TIME_INTERVAL))
    except vol.Invalid:
        errors[CONF_TIME_INTERVAL] = "invalid_interval"
        interval = None

    file_path = normalize_file_path(str(user_input.get(CONF_FILE_PATH, "")))
    if not file_path:
        errors[CONF_FILE_PATH] = "invalid_path"

    file_pattern = str(user_input.get(CONF_FILE_PATTERN, "")).strip()
    if not file_pattern:
        errors[CONF_FILE_PATTERN] = "invalid_pattern"

    try:
        columns = parse_columns(str(user_input.get(CONF_COLUMNS, "")))
    except InvalidColumns:
        errors[CONF_COLUMNS] = "invalid_columns"
        columns = None

    if errors or interval is None or columns is None:
        return None, errors

    return {
        CONF_TIME_INTERVAL: interval,
        CONF_FILE_PATH: file_path,
        CONF_FILE_PATTERN: file_pattern,
        CONF_COLUMNS: columns,
    }, {}


class CSVLoggerConfigFlowHandler(config_entries.ConfigFlow, domain=DOMAIN):
    """Handle creating CSV Logger entries."""

    VERSION = CONFIG_ENTRY_VERSION

    async def async_step_user(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Add one logger."""
        errors: dict[str, str] = {}
        if user_input is not None:
            data, errors = await self._validate_new_entry(user_input)
            if data is not None:
                return self.async_create_entry(
                    title=data[CONF_FILE_PATTERN], data=data
                )

        return self.async_show_form(
            step_id="user",
            data_schema=form_schema(user_input),
            errors=errors,
        )

    async def async_step_import(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Import one YAML table without changing an entry that already exists."""
        if user_input is None:
            return self.async_abort(reason="missing_import_data")

        file_path = normalize_file_path(str(user_input.get(CONF_FILE_PATH, "")))
        file_pattern = str(user_input.get(CONF_FILE_PATTERN, "")).strip()
        try:
            interval = _interval(user_input.get(CONF_TIME_INTERVAL))
            columns = validate_columns(user_input.get(CONF_COLUMNS))
        except (InvalidColumns, vol.Invalid):
            return self.async_abort(reason="invalid_import_data")
        if not file_path or not file_pattern:
            return self.async_abort(reason="invalid_import_data")

        data = {
            CONF_TIME_INTERVAL: interval,
            CONF_FILE_PATH: file_path,
            CONF_FILE_PATTERN: file_pattern,
            CONF_COLUMNS: columns,
        }
        await self.async_set_unique_id(
            entry_unique_id(data[CONF_FILE_PATH], data[CONF_FILE_PATTERN])
        )
        self._abort_if_unique_id_configured()
        return self.async_create_entry(title=data[CONF_FILE_PATTERN], data=data)

    async def _validate_new_entry(
        self, user_input: dict[str, Any]
    ) -> tuple[dict[str, Any] | None, dict[str, str]]:
        """Validate input and reserve the unique id, or return form errors."""
        data, errors = validate_form_input(user_input)
        if data is None:
            return None, errors

        unique_id = entry_unique_id(data[CONF_FILE_PATH], data[CONF_FILE_PATTERN])
        await self.async_set_unique_id(unique_id)
        if self.hass.config_entries.async_entry_for_domain_unique_id(
            DOMAIN, unique_id
        ):
            return None, {"base": "already_configured"}
        return data, {}

    @staticmethod
    @callback
    def async_get_options_flow(
        config_entry: ConfigEntry,
    ) -> CSVLoggerOptionsFlow:
        """Return the options flow for an existing logger."""
        return CSVLoggerOptionsFlow()


class CSVLoggerOptionsFlow(config_entries.OptionsFlow):
    """Edit one CSV Logger entry."""

    async def async_step_init(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Show and save the logger configuration."""
        entry = self.config_entry
        errors: dict[str, str] = {}
        if user_input is not None:
            data, errors = validate_form_input(user_input)
            if data is not None:
                data[CONF_COLUMNS] = preserve_multiline_templates(
                    data[CONF_COLUMNS], entry.data.get(CONF_COLUMNS, [])
                )
                unique_id = entry_unique_id(
                    data[CONF_FILE_PATH], data[CONF_FILE_PATTERN]
                )
                existing = self.hass.config_entries.async_entry_for_domain_unique_id(
                    DOMAIN, unique_id
                )
                if existing is not None and existing.entry_id != entry.entry_id:
                    errors["base"] = "already_configured"
                else:
                    title = entry.title
                    if title == entry.data.get(CONF_FILE_PATTERN):
                        title = data[CONF_FILE_PATTERN]
                    self.hass.config_entries.async_update_entry(
                        entry,
                        data=data,
                        title=title,
                        unique_id=unique_id,
                    )
                    return self.async_create_entry(title="", data={})

        defaults = user_input or {
            CONF_TIME_INTERVAL: entry.data.get(CONF_TIME_INTERVAL, 60),
            CONF_FILE_PATH: entry.data.get(CONF_FILE_PATH, ""),
            CONF_FILE_PATTERN: entry.data.get(CONF_FILE_PATTERN, ""),
            CONF_COLUMNS: columns_to_text(entry.data.get(CONF_COLUMNS, [])),
        }
        return self.async_show_form(
            step_id="init",
            data_schema=form_schema(defaults),
            errors=errors,
        )
