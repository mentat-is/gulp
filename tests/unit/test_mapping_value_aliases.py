"""Value aliases when an input field has no explicit mapping."""

import pytest

from gulp.api.mapping.models import GulpMapping
from gulp.config import GulpConfig
from gulp.plugins.json import Plugin
from gulp.structs import GulpPluginParameters

pytestmark = [pytest.mark.unit, pytest.mark.asyncio]


@pytest.fixture
def plugin(monkeypatch: pytest.MonkeyPatch) -> Plugin:
    """Use a real parser and control the server's unmapped-field policy."""
    monkeypatch.setattr(
        GulpConfig, "ingestion_allow_unmapped_fields", lambda self: True
    )
    parser = Plugin("/tmp/json.py", "gulp.plugins.json")
    parser._plugin_params = GulpPluginParameters()
    parser._mapping_id = "audit"
    parser._mappings = {
        "audit": GulpMapping(
            value_aliases={"network.direction": {"default": {"IN": "inbound"}}}
        )
    }
    return parser


async def test_unmapped_fields_preserve_original_values(plugin: Plugin) -> None:
    """An alias for an output field must not rewrite the unmapped container."""
    doc = {"gulp.unmapped": {"other": "IN"}}
    result = await plugin._process_key("network.direction", "IN", doc)
    assert result == {"gulp.unmapped": {"other": "IN", "network.direction": "IN"}}


async def test_unmapped_as_is_uses_alias_for_its_own_key(plugin: Plugin) -> None:
    """Top-level pass-through fields can be addressed by their original names."""
    plugin.selected_mapping().unmapped_as_is = True
    assert await plugin._process_key("network.direction", "IN", {}) == {
        "network.direction": "inbound"
    }
    assert await plugin._process_key("other", "IN", {}) == {"other": "IN"}
    assert await plugin._process_key("other", "", {}) == {}


async def test_aliases_do_not_enable_unmapped_fields(plugin: Plugin) -> None:
    """A request that drops unmapped fields still drops aliased input."""
    plugin._plugin_params.override_allow_unmapped_fields = False
    assert await plugin._process_key("network.direction", "IN", {}) == {}
