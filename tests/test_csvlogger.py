# Copyright (c) 2026 Vladimir Kozlov <vkozloff@gmail.com>
# SPDX-License-Identifier: MIT

"""Tests for CSVLogger configuration and lifecycle behavior."""

import asyncio
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, Mock

import pytest
import voluptuous as vol

from homeassistant import data_entry_flow
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant

from csvlogger import (
    CONFIG_SCHEMA,
    async_flush,
    async_migrate_entry,
    async_setup,
    async_setup_entry,
    async_update_listener,
    async_unload_entry,
)
from csvlogger.columns import (
    InvalidColumns,
    columns_to_text,
    parse_columns,
    validate_columns,
)
from csvlogger.config_flow import (
    CSVLoggerConfigFlowHandler,
    CSVLoggerOptionsFlow,
    entry_unique_id,
)
from csvlogger.const import (
    CONF_COLUMNS,
    CONF_FILE_PATH,
    CONF_FILE_PATTERN,
    CONF_TABLES,
    CONF_TIME_INTERVAL,
    DOMAIN,
)
from csvlogger.gateway import CSVLoggerService, Gateway


TABLE: dict[str, Any] = {
    CONF_FILE_PATH: "/tmp/csvlogger",
    CONF_FILE_PATTERN: "%Y-%m-%d.csv",
    CONF_COLUMNS: [{"name": "sample", "template": "{{ 42 }}"}],
}

VALID_CONFIG: dict[str, Any] = {
    DOMAIN: {
        CONF_TABLES: [TABLE],
    }
}


def test_config_schema_accepts_yaml_and_applies_defaults():
    validated = cast(dict[str, Any], CONFIG_SCHEMA(VALID_CONFIG))
    validated_domain = validated[DOMAIN]
    assert validated_domain[CONF_TIME_INTERVAL] == 60
    assert validated_domain[CONF_TABLES][0][CONF_COLUMNS] == TABLE[CONF_COLUMNS]


@pytest.mark.parametrize(
    "config",
    [
        {DOMAIN: {CONF_TABLES: [{"file_pattern": "%Y.csv"}]}},
        {
            DOMAIN: {
                CONF_TABLES: [
                    {
                        CONF_FILE_PATH: "/tmp/csvlogger",
                        CONF_FILE_PATTERN: "%Y.csv",
                        CONF_COLUMNS: [{"name": "missing template"}],
                    }
                ]
            }
        },
        {DOMAIN: {CONF_TIME_INTERVAL: 0}},
    ],
)
def test_config_schema_rejects_malformed_yaml(config):
    with pytest.raises(vol.Invalid):
        CONFIG_SCHEMA(config)


def test_parse_columns_preserves_pipes_and_ignores_blank_lines():
    text = """
    ts | {{ now().strftime('%Y-%m-%d %H:%M:%S') }}

    value | {{ states('sensor.test') | float(0) }}
    """

    assert parse_columns(text) == [
        {
            "name": "ts",
            "template": "{{ now().strftime('%Y-%m-%d %H:%M:%S') }}",
        },
        {
            "name": "value",
            "template": "{{ states('sensor.test') | float(0) }}",
        },
    ]


@pytest.mark.parametrize(
    "text",
    ["", "missing separator", " | {{ 1 }}", "name | ", "\n\n"],
)
def test_parse_columns_rejects_invalid_lines(text):
    with pytest.raises(InvalidColumns):
        parse_columns(text)


def test_columns_round_trip_multiline_template():
    columns = [
        {
            "name": "door",
            "template": (
                "{% if is_state('binary_sensor.door', 'on') %}\n"
                "  {{ 1 | int }}\n"
                "{% else %}\n"
                "  {{ 0 | int }}\n"
                "{% endif %}"
            ),
        },
        {"name": "temp", "template": "{{ states('sensor.temp') | float(0) }}"},
    ]

    text = columns_to_text(columns)
    assert len(text.splitlines()) == 2
    assert parse_columns(text) == [
        {
            "name": "door",
            "template": (
                "{% if is_state('binary_sensor.door', 'on') %} "
                "{{ 1 | int }} {% else %} {{ 0 | int }} {% endif %}"
            ),
        },
        {"name": "temp", "template": "{{ states('sensor.temp') | float(0) }}"},
    ]


def test_entry_unique_id_normalizes_path_and_whitespace():
    assert entry_unique_id(" /tmp/csvlogger/ ", " %Y.csv ") == entry_unique_id(
        "/tmp/csvlogger", "%Y.csv"
    )
    assert entry_unique_id("/tmp/a/../csvlogger", "%Y.csv") == entry_unique_id(
        "/tmp/csvlogger", "%Y.csv"
    )


@pytest.mark.asyncio
async def test_setup_starts_one_import_flow_per_yaml_table(monkeypatch):
    second_table = {
        CONF_FILE_PATH: "/tmp/other",
        CONF_FILE_PATTERN: "%Y.csv",
        CONF_COLUMNS: [{"name": "other", "template": "{{ 1 }}"}],
    }
    config = {
        DOMAIN: {
            CONF_TIME_INTERVAL: 30,
            CONF_TABLES: [TABLE, second_table],
        }
    }
    pending = []
    flow_init = AsyncMock()
    imported = AsyncMock(return_value=False)
    mark_imported = AsyncMock()
    monkeypatch.setattr("csvlogger._async_yaml_imported", imported)
    monkeypatch.setattr("csvlogger._async_mark_yaml_imported", mark_imported)
    hass = cast(
        HomeAssistant,
        SimpleNamespace(
            config_entries=SimpleNamespace(
                flow=SimpleNamespace(async_init=flow_init),
                async_entries=Mock(return_value=[]),
            ),
            async_create_task=lambda coroutine: pending.append(coroutine),
            services=Mock(),
        ),
    )

    await async_setup(hass, config)
    for coroutine in pending:
        await coroutine

    imported.assert_awaited_once_with(hass)
    mark_imported.assert_awaited_once_with(hass)
    assert flow_init.await_count == 2
    flow_init.assert_any_await(
        DOMAIN,
        context={"source": "import"},
        data={
            CONF_TIME_INTERVAL: 30,
            CONF_FILE_PATH: TABLE[CONF_FILE_PATH],
            CONF_FILE_PATTERN: TABLE[CONF_FILE_PATTERN],
            CONF_COLUMNS: TABLE[CONF_COLUMNS],
        },
    )
    flow_init.assert_any_await(
        DOMAIN,
        context={"source": "import"},
        data={
            CONF_TIME_INTERVAL: 30,
            CONF_FILE_PATH: second_table[CONF_FILE_PATH],
            CONF_FILE_PATTERN: second_table[CONF_FILE_PATTERN],
            CONF_COLUMNS: second_table[CONF_COLUMNS],
        },
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("already_imported,existing_entries", [(True, []), (False, [object()])])
async def test_setup_skips_yaml_import_when_already_imported_or_entries_exist(
    monkeypatch, already_imported, existing_entries
):
    flow_init = AsyncMock()
    imported = AsyncMock(return_value=already_imported)
    mark_imported = AsyncMock()
    monkeypatch.setattr("csvlogger._async_yaml_imported", imported)
    monkeypatch.setattr("csvlogger._async_mark_yaml_imported", mark_imported)
    hass = cast(
        HomeAssistant,
        SimpleNamespace(
            config_entries=SimpleNamespace(
                flow=SimpleNamespace(async_init=flow_init),
                async_entries=Mock(return_value=existing_entries),
            ),
            async_create_task=Mock(),
            services=Mock(),
        ),
    )

    await async_setup(hass, VALID_CONFIG)

    flow_init.assert_not_called()
    hass.async_create_task.assert_not_called()
    if already_imported:
        mark_imported.assert_not_awaited()
    else:
        mark_imported.assert_awaited_once_with(hass)


@pytest.mark.asyncio
async def test_setup_registers_flush_service(monkeypatch):
    hass = cast(HomeAssistant, SimpleNamespace(services=Mock()))
    flush = AsyncMock()
    register_service = Mock()
    monkeypatch.setattr("csvlogger.async_flush", flush)
    monkeypatch.setattr("csvlogger.async_register_admin_service", register_service)

    assert await async_setup(hass, {})

    register_service.assert_called_once()
    assert register_service.call_args.args[:3] == (hass, DOMAIN, "flush")
    handler = register_service.call_args.args[3]
    await handler(Mock())
    flush.assert_awaited_once_with(hass)


@pytest.mark.asyncio
async def test_yaml_import_creates_entry_without_overwriting_existing():
    data = {
        CONF_TIME_INTERVAL: 60,
        CONF_FILE_PATH: TABLE[CONF_FILE_PATH],
        CONF_FILE_PATTERN: TABLE[CONF_FILE_PATTERN],
        CONF_COLUMNS: TABLE[CONF_COLUMNS],
    }
    unique_id = entry_unique_id(TABLE[CONF_FILE_PATH], TABLE[CONF_FILE_PATTERN])

    flow = Mock()
    flow.async_set_unique_id = AsyncMock()
    flow.async_create_entry = Mock(return_value="created")
    flow._abort_if_unique_id_configured = Mock()

    result = await CSVLoggerConfigFlowHandler.async_step_import(flow, data)

    assert result == "created"
    flow.async_set_unique_id.assert_awaited_once_with(unique_id)
    flow._abort_if_unique_id_configured.assert_called_once_with()
    flow.async_create_entry.assert_called_once_with(
        title=TABLE[CONF_FILE_PATTERN], data=data
    )

    flow.async_create_entry.reset_mock()
    flow._abort_if_unique_id_configured.side_effect = data_entry_flow.AbortFlow(
        "already_configured"
    )
    with pytest.raises(data_entry_flow.AbortFlow):
        await CSVLoggerConfigFlowHandler.async_step_import(flow, data)
    flow.async_create_entry.assert_not_called()


@pytest.mark.asyncio
async def test_yaml_import_missing_data_aborts_and_normalizes_paths():
    flow = Mock()
    flow.async_abort = Mock(return_value="aborted")
    assert (
        await CSVLoggerConfigFlowHandler.async_step_import(flow, None)
        == "aborted"
    )
    flow.async_abort.assert_called_once_with(reason="missing_import_data")

    flow.async_set_unique_id = AsyncMock()
    flow.async_create_entry = Mock(return_value="created")
    flow._abort_if_unique_id_configured = Mock()

    await CSVLoggerConfigFlowHandler.async_step_import(
        flow,
        {
            CONF_TIME_INTERVAL: 60,
            CONF_FILE_PATH: " /tmp/csvlogger/ ",
            CONF_FILE_PATTERN: " %Y-%m-%d.csv ",
            CONF_COLUMNS: TABLE[CONF_COLUMNS],
        },
    )

    flow.async_set_unique_id.assert_awaited_once_with(
        entry_unique_id("/tmp/csvlogger", "%Y-%m-%d.csv")
    )
    flow.async_create_entry.assert_called_once_with(
        title="%Y-%m-%d.csv",
        data={
            CONF_TIME_INTERVAL: 60,
            CONF_FILE_PATH: "/tmp/csvlogger",
            CONF_FILE_PATTERN: "%Y-%m-%d.csv",
            CONF_COLUMNS: TABLE[CONF_COLUMNS],
        },
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "data",
    [
        {
            CONF_TIME_INTERVAL: 60,
            CONF_FILE_PATH: "   ",
            CONF_FILE_PATTERN: "%Y.csv",
            CONF_COLUMNS: TABLE[CONF_COLUMNS],
        },
        {
            CONF_TIME_INTERVAL: 60,
            CONF_FILE_PATH: "/tmp/csvlogger",
            CONF_FILE_PATTERN: " ",
            CONF_COLUMNS: TABLE[CONF_COLUMNS],
        },
        {
            CONF_TIME_INTERVAL: 60,
            CONF_FILE_PATH: "/tmp/csvlogger",
            CONF_FILE_PATTERN: "%Y.csv",
            CONF_COLUMNS: [],
        },
        {
            CONF_TIME_INTERVAL: 0,
            CONF_FILE_PATH: "/tmp/csvlogger",
            CONF_FILE_PATTERN: "%Y.csv",
            CONF_COLUMNS: TABLE[CONF_COLUMNS],
        },
    ],
)
async def test_yaml_import_rejects_invalid_table(data):
    flow = Mock()
    flow.async_abort = Mock(return_value="aborted")
    flow.async_set_unique_id = AsyncMock()
    flow.async_create_entry = Mock()

    assert (
        await CSVLoggerConfigFlowHandler.async_step_import(flow, data)
        == "aborted"
    )
    flow.async_abort.assert_called_once_with(reason="invalid_import_data")
    flow.async_set_unique_id.assert_not_awaited()
    flow.async_create_entry.assert_not_called()


def test_validate_columns_preserves_template_and_rejects_invalid():
    columns = [{"name": "sample", "template": " {{ 1 }} "}]
    assert validate_columns(columns) == columns
    for invalid in ([], "sample", [{"name": " "}], [{"template": "{{ 1 }}"}]):
        with pytest.raises(InvalidColumns):
            validate_columns(invalid)


@pytest.mark.asyncio
async def test_user_flow_creates_entry():
    hass = cast(
        HomeAssistant,
        SimpleNamespace(
            config_entries=SimpleNamespace(
                async_entry_for_domain_unique_id=Mock(return_value=None),
            )
        ),
    )
    flow = CSVLoggerConfigFlowHandler()
    flow.hass = hass
    flow.async_set_unique_id = AsyncMock()
    flow.async_create_entry = Mock(return_value="created")

    result = await flow.async_step_user(
        {
            CONF_TIME_INTERVAL: 30.0,
            CONF_FILE_PATH: " /tmp/csvlogger/ ",
            CONF_FILE_PATTERN: " %Y.csv ",
            CONF_COLUMNS: "sample | {{ 42 }}",
        }
    )

    assert result == "created"
    flow.async_set_unique_id.assert_awaited_once_with(
        entry_unique_id("/tmp/csvlogger", "%Y.csv")
    )
    flow.async_create_entry.assert_called_once_with(
        title="%Y.csv",
        data={
            CONF_TIME_INTERVAL: 30,
            CONF_FILE_PATH: "/tmp/csvlogger",
            CONF_FILE_PATTERN: "%Y.csv",
            CONF_COLUMNS: [{"name": "sample", "template": "{{ 42 }}"}],
        },
    )


@pytest.mark.asyncio
async def test_user_flow_reports_validation_errors_and_duplicates():
    hass = cast(
        HomeAssistant,
        SimpleNamespace(
            config_entries=SimpleNamespace(
                async_entry_for_domain_unique_id=Mock(
                    return_value=SimpleNamespace(entry_id="existing")
                ),
            )
        ),
    )
    flow = CSVLoggerConfigFlowHandler()
    flow.hass = hass
    flow.async_set_unique_id = AsyncMock()
    flow.async_show_form = Mock(side_effect=lambda **kwargs: kwargs)

    invalid_result = await flow.async_step_user(
        {
            CONF_TIME_INTERVAL: 1.5,
            CONF_FILE_PATH: "   ",
            CONF_FILE_PATTERN: "",
            CONF_COLUMNS: "missing separator",
        }
    )
    assert invalid_result["errors"] == {
        CONF_TIME_INTERVAL: "invalid_interval",
        CONF_FILE_PATH: "invalid_path",
        CONF_FILE_PATTERN: "invalid_pattern",
        CONF_COLUMNS: "invalid_columns",
    }

    duplicate_result = await flow.async_step_user(
        {
            CONF_TIME_INTERVAL: 60,
            CONF_FILE_PATH: TABLE[CONF_FILE_PATH],
            CONF_FILE_PATTERN: TABLE[CONF_FILE_PATTERN],
            CONF_COLUMNS: "sample | {{ 42 }}",
        }
    )
    assert duplicate_result["errors"] == {"base": "already_configured"}


@pytest.mark.asyncio
async def test_options_update_changes_entry_and_reloads():
    entry = cast(
        ConfigEntry,
        SimpleNamespace(
            entry_id="csvlogger-entry",
            title=TABLE[CONF_FILE_PATTERN],
            data={
                CONF_TIME_INTERVAL: 60,
                CONF_FILE_PATH: TABLE[CONF_FILE_PATH],
                CONF_FILE_PATTERN: TABLE[CONF_FILE_PATTERN],
                CONF_COLUMNS: TABLE[CONF_COLUMNS],
            },
        ),
    )
    hass = cast(
        HomeAssistant,
        SimpleNamespace(
            config_entries=SimpleNamespace(
                async_get_known_entry=Mock(return_value=entry),
                async_entry_for_domain_unique_id=Mock(return_value=None),
                async_update_entry=Mock(),
            )
        ),
    )
    flow = CSVLoggerOptionsFlow()
    flow.hass = hass
    flow.handler = entry.entry_id
    flow.async_create_entry = Mock(return_value="saved")

    result = await flow.async_step_init(
        {
            CONF_TIME_INTERVAL: 15,
            CONF_FILE_PATH: "/tmp/updated",
            CONF_FILE_PATTERN: "%Y.csv",
            CONF_COLUMNS: "updated | {{ 42 }}",
        }
    )

    assert result == "saved"
    hass.config_entries.async_update_entry.assert_called_once()
    updated = hass.config_entries.async_update_entry.call_args.kwargs
    assert updated["data"] == {
        CONF_TIME_INTERVAL: 15,
        CONF_FILE_PATH: "/tmp/updated",
        CONF_FILE_PATTERN: "%Y.csv",
        CONF_COLUMNS: [{"name": "updated", "template": "{{ 42 }}"}],
    }
    assert updated["title"] == "%Y.csv"


@pytest.mark.asyncio
async def test_options_preserves_multiline_templates_when_saving():
    multiline_template = (
        "{% if is_state('binary_sensor.door', 'on') %}\n"
        "  {{ 1 | int }}\n"
        "{% else %}\n"
        "  {{ 0 | int }}\n"
        "{% endif %}"
    )
    entry = cast(
        ConfigEntry,
        SimpleNamespace(
            entry_id="csvlogger-entry",
            title=TABLE[CONF_FILE_PATTERN],
            data={
                CONF_TIME_INTERVAL: 60,
                CONF_FILE_PATH: TABLE[CONF_FILE_PATH],
                CONF_FILE_PATTERN: TABLE[CONF_FILE_PATTERN],
                CONF_COLUMNS: [
                    {"name": "door", "template": multiline_template},
                    {"name": "temp", "template": "{{ 42 }}"},
                ],
            },
        ),
    )
    update_entry = Mock()
    hass = cast(
        HomeAssistant,
        SimpleNamespace(
            config_entries=SimpleNamespace(
                async_get_known_entry=Mock(return_value=entry),
                async_entry_for_domain_unique_id=Mock(return_value=None),
                async_update_entry=update_entry,
            )
        ),
    )
    flow = CSVLoggerOptionsFlow()
    flow.hass = hass
    flow.handler = entry.entry_id
    flow.async_create_entry = Mock(return_value="saved")

    result = await flow.async_step_init(
        {
            CONF_TIME_INTERVAL: 15,
            CONF_FILE_PATH: TABLE[CONF_FILE_PATH],
            CONF_FILE_PATTERN: TABLE[CONF_FILE_PATTERN],
            CONF_COLUMNS: columns_to_text(entry.data[CONF_COLUMNS]),
        }
    )

    assert result == "saved"
    updated_columns = update_entry.call_args.kwargs["data"][CONF_COLUMNS]
    assert updated_columns[0] == {
        "name": "door",
        "template": multiline_template,
    }


@pytest.mark.asyncio
async def test_options_rejects_duplicate_and_invalid_and_preserves_custom_title():
    entry = cast(
        ConfigEntry,
        SimpleNamespace(
            entry_id="first",
            title="Custom Logger Name",
            data={
                CONF_TIME_INTERVAL: 60,
                CONF_FILE_PATH: TABLE[CONF_FILE_PATH],
                CONF_FILE_PATTERN: TABLE[CONF_FILE_PATTERN],
                CONF_COLUMNS: TABLE[CONF_COLUMNS],
            },
        ),
    )
    existing_lookup = Mock(return_value=SimpleNamespace(entry_id="second"))
    update_entry = Mock()
    hass = cast(
        HomeAssistant,
        SimpleNamespace(
            config_entries=SimpleNamespace(
                async_get_known_entry=Mock(return_value=entry),
                async_entry_for_domain_unique_id=existing_lookup,
                async_update_entry=update_entry,
            )
        ),
    )
    flow = CSVLoggerOptionsFlow()
    flow.hass = hass
    flow.handler = entry.entry_id
    flow.async_create_entry = Mock(return_value="saved")
    flow.async_show_form = Mock(side_effect=lambda **kwargs: kwargs)

    invalid_result = await flow.async_step_init(
        {
            CONF_TIME_INTERVAL: 0,
            CONF_FILE_PATH: "",
            CONF_FILE_PATTERN: "%Y.csv",
            CONF_COLUMNS: "bad",
        }
    )
    assert invalid_result["errors"] == {
        CONF_TIME_INTERVAL: "invalid_interval",
        CONF_FILE_PATH: "invalid_path",
        CONF_COLUMNS: "invalid_columns",
    }
    update_entry.assert_not_called()

    duplicate_result = await flow.async_step_init(
        {
            CONF_TIME_INTERVAL: 60,
            CONF_FILE_PATH: "/tmp/other",
            CONF_FILE_PATTERN: "%Y.csv",
            CONF_COLUMNS: "sample | {{ 42 }}",
        }
    )
    assert duplicate_result["errors"] == {"base": "already_configured"}
    update_entry.assert_not_called()

    existing_lookup.return_value = None
    result = await flow.async_step_init(
        {
            CONF_TIME_INTERVAL: 30,
            CONF_FILE_PATH: "/tmp/renamed",
            CONF_FILE_PATTERN: "%Y.csv",
            CONF_COLUMNS: "sample | {{ 42 }}",
        }
    )
    assert result == "saved"
    assert update_entry.call_args.kwargs["title"] == "Custom Logger Name"


@pytest.mark.asyncio
async def test_entry_update_reloads_integration():
    config_entries = SimpleNamespace(async_reload=AsyncMock())
    hass = cast(
        HomeAssistant, SimpleNamespace(config_entries=config_entries)
    )
    entry = cast(ConfigEntry, SimpleNamespace(entry_id="csvlogger-entry"))

    await async_update_listener(hass, entry)

    config_entries.async_reload.assert_awaited_once_with(entry.entry_id)


@pytest.mark.asyncio
async def test_migrate_legacy_entry_splits_tables():
    second_table = {
        CONF_FILE_PATH: "/tmp/other",
        CONF_FILE_PATTERN: "%Y.csv",
        CONF_COLUMNS: [{"name": "other", "template": "{{ 1 }}"}],
    }
    entry = cast(
        ConfigEntry,
        SimpleNamespace(
            entry_id="legacy-entry",
            version=1,
            data={
                CONF_TIME_INTERVAL: 30,
                CONF_TABLES: [TABLE, second_table],
            },
        ),
    )
    update_entry = Mock()
    flow_init = AsyncMock()
    pending = []
    hass = cast(
        HomeAssistant,
        SimpleNamespace(
            config_entries=SimpleNamespace(
                async_entry_for_domain_unique_id=Mock(return_value=None),
                async_update_entry=update_entry,
                flow=SimpleNamespace(async_init=flow_init),
            ),
            async_create_task=lambda coroutine: pending.append(coroutine),
        ),
    )

    assert await async_migrate_entry(hass, entry)

    update_entry.assert_called_once_with(
        entry,
        unique_id=entry_unique_id(
            TABLE[CONF_FILE_PATH], TABLE[CONF_FILE_PATTERN]
        ),
        title=TABLE[CONF_FILE_PATTERN],
        data={
            CONF_TIME_INTERVAL: 30,
            CONF_FILE_PATH: TABLE[CONF_FILE_PATH],
            CONF_FILE_PATTERN: TABLE[CONF_FILE_PATTERN],
            CONF_COLUMNS: TABLE[CONF_COLUMNS],
        },
        version=2,
    )
    assert len(pending) == 1
    await pending[0]
    flow_init.assert_awaited_once_with(
        DOMAIN,
        context={"source": "import"},
        data={
            CONF_TIME_INTERVAL: 30,
            CONF_FILE_PATH: second_table[CONF_FILE_PATH],
            CONF_FILE_PATTERN: second_table[CONF_FILE_PATTERN],
            CONF_COLUMNS: second_table[CONF_COLUMNS],
        },
    )


@pytest.mark.asyncio
async def test_migrate_legacy_entry_skips_existing_and_invalid_tables():
    entry = cast(
        ConfigEntry,
        SimpleNamespace(
            entry_id="legacy-entry",
            version=1,
            data={
                CONF_TIME_INTERVAL: 30,
                CONF_TABLES: [
                    {
                        CONF_FILE_PATH: "/tmp/existing",
                        CONF_FILE_PATTERN: "%Y.csv",
                        CONF_COLUMNS: [{"name": "a", "template": "{{ 1 }}"}],
                    },
                    {
                        CONF_FILE_PATH: "/tmp/valid",
                        CONF_FILE_PATTERN: "%Y.csv",
                        CONF_COLUMNS: [{"name": "b", "template": "{{ 2 }}"}],
                    },
                    {CONF_FILE_PATH: " ", CONF_FILE_PATTERN: "%Y.csv"},
                ],
            },
        ),
    )
    update_entry = Mock()
    existing_lookup = Mock(
        side_effect=[
            SimpleNamespace(entry_id="existing-entry"),
            None,
        ]
    )
    hass = cast(
        HomeAssistant,
        SimpleNamespace(
            config_entries=SimpleNamespace(
                async_entry_for_domain_unique_id=existing_lookup,
                async_update_entry=update_entry,
                flow=SimpleNamespace(async_init=AsyncMock()),
            ),
            async_create_task=Mock(),
        ),
    )

    assert await async_migrate_entry(hass, entry)

    update_entry.assert_called_once()
    assert update_entry.call_args.kwargs["data"][CONF_FILE_PATH] == "/tmp/valid"
    assert update_entry.call_args.kwargs["unique_id"] == entry_unique_id(
        "/tmp/valid", "%Y.csv"
    )


@pytest.mark.asyncio
async def test_migrate_legacy_entry_without_valid_tables_is_inert():
    entry = cast(
        ConfigEntry,
        SimpleNamespace(
            entry_id="legacy-entry",
            version=1,
            data={CONF_TIME_INTERVAL: 30, CONF_TABLES: []},
        ),
    )
    update_entry = Mock()
    hass = cast(
        HomeAssistant,
        SimpleNamespace(
            config_entries=SimpleNamespace(async_update_entry=update_entry),
        ),
    )

    assert await async_migrate_entry(hass, entry)
    update_entry.assert_called_once_with(
        entry,
        data={CONF_TIME_INTERVAL: 30},
        version=2,
    )


@pytest.mark.asyncio
async def test_setup_entry_skips_inert_migrated_entry(monkeypatch):
    entry = cast(
        ConfigEntry,
        SimpleNamespace(entry_id="csvlogger-entry", data={CONF_TIME_INTERVAL: 60}),
    )
    create_gateway = Mock()
    monkeypatch.setattr("csvlogger.create_csvlogger_gateway", create_gateway)
    hass = cast(HomeAssistant, SimpleNamespace(data={}))

    assert await async_setup_entry(hass, entry)
    create_gateway.assert_not_called()


@pytest.mark.asyncio
async def test_setup_entry_stores_one_gateway_per_entry(monkeypatch):
    entry = cast(ConfigEntry, SimpleNamespace(
        entry_id="csvlogger-entry",
        data={
            CONF_TIME_INTERVAL: 60,
            CONF_FILE_PATH: TABLE[CONF_FILE_PATH],
            CONF_FILE_PATTERN: TABLE[CONF_FILE_PATTERN],
            CONF_COLUMNS: TABLE[CONF_COLUMNS],
        },
        add_update_listener=Mock(return_value="update-unload"),
        async_on_unload=Mock(),
    ))
    gateway = SimpleNamespace(
        async_added_to_hass=AsyncMock(),
        stop_processing=Mock(),
    )
    create_gateway = Mock(return_value=gateway)
    monkeypatch.setattr("csvlogger.create_csvlogger_gateway", create_gateway)
    hass = cast(
        HomeAssistant,
        SimpleNamespace(
            data={},
            bus=SimpleNamespace(async_listen_once=Mock(return_value="stop-unload")),
        ),
    )

    assert await async_setup_entry(hass, entry)

    create_gateway.assert_called_once_with(entry, hass)
    gateway.async_added_to_hass.assert_awaited_once()
    assert hass.data[DOMAIN][entry.entry_id] is gateway


@pytest.mark.asyncio
async def test_gateway_shutdown_waits_for_task_and_flushes():
    gateway = Gateway(None, SimpleNamespace())
    csv_file_service = AsyncMock()
    gateway._csv_file_service = csv_file_service
    gateway._data_logging_task = asyncio.create_task(
        gateway.data_logging_loop(60, csv_file_service)
    )
    await asyncio.sleep(0)

    await gateway.async_shutdown()

    assert gateway._data_logging_task is None
    csv_file_service.flush.assert_awaited_once()


@pytest.mark.asyncio
async def test_unload_removes_only_the_requested_gateway():
    entry = cast(ConfigEntry, SimpleNamespace(entry_id="first"))
    first_gateway = SimpleNamespace(async_shutdown=AsyncMock())
    second_gateway = SimpleNamespace(async_shutdown=AsyncMock())
    hass = cast(
        HomeAssistant,
        SimpleNamespace(
            data={
                DOMAIN: {
                    "first": first_gateway,
                    "second": second_gateway,
                }
            }
        ),
    )

    assert await async_unload_entry(hass, entry)

    first_gateway.async_shutdown.assert_awaited_once()
    assert "first" not in hass.data[DOMAIN]
    assert hass.data[DOMAIN]["second"] is second_gateway


@pytest.mark.asyncio
async def test_gateway_async_flush_delegates_to_service():
    gateway = Gateway(None, SimpleNamespace())
    await gateway.async_flush()

    csv_file_service = AsyncMock()
    gateway._csv_file_service = csv_file_service
    await gateway.async_flush()
    csv_file_service.flush.assert_awaited_once()


@pytest.mark.asyncio
async def test_flush_calls_every_loaded_gateway():
    first_gateway = SimpleNamespace(async_flush=AsyncMock())
    second_gateway = SimpleNamespace(async_flush=AsyncMock())
    hass = cast(
        HomeAssistant,
        SimpleNamespace(
            data={
                DOMAIN: {
                    "first": first_gateway,
                    "second": second_gateway,
                }
            }
        ),
    )

    await async_flush(hass)

    first_gateway.async_flush.assert_awaited_once()
    second_gateway.async_flush.assert_awaited_once()


@pytest.mark.asyncio
async def test_csvlogger_instances_own_their_processors(monkeypatch):
    first_processor = AsyncMock()
    second_processor = AsyncMock()
    processor_factory = Mock(side_effect=[first_processor, second_processor])
    monkeypatch.setattr("csvlogger.gateway.CSVFileProcessor", processor_factory)

    first = CSVLoggerService([TABLE], None)
    second = CSVLoggerService([TABLE], None)

    await first.execute()

    assert first._file_processors is not second._file_processors
    first_processor.execute.assert_awaited_once()
    second_processor.execute.assert_not_awaited()
