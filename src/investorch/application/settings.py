"""One coherent pair of saved and active settings per running service."""

import asyncio
from dataclasses import replace

from investorch.application.artifacts import remember_legacy_directory
from investorch.config import ConfigChangedError, ConfigError, CoreConfig, prepare_settings, write_private
from investorch.config_schema import BusinessConfig
from investorch.contracts import rpc
from investorch.maintenance.scope import reserve_workspace_path


class Settings:
    def __init__(self, config: CoreConfig):
        self._lock = asyncio.Lock()
        self.active = config
        self.saved = config
        self.pending: list[str] = []

    def _prepare(self, saved: CoreConfig) -> tuple[CoreConfig, list[str]]:
        values = saved.public()
        pending = []
        for section, group in values.items():
            model = type(getattr(saved._values, section))
            for field, value in group.items():
                mode = model.model_fields[field].json_schema_extra["apply_mode"]
                key = f"{section}.{field}"
                if mode == "restart_required" and value != self.active[key]:
                    pending.append(key)
                    group[field] = self.active[key]
        active = replace(saved, _values=BusinessConfig.model_validate(values))
        if active.backtest_artifact_dir != self.active.backtest_artifact_dir:
            remember_legacy_directory(self.active)
        return active, sorted(pending)

    def _update(self, payload: rpc.Update):
        if payload.expected is not None and self.saved.revision != payload.expected:
            raise ConfigChangedError("Configuration changed. Read the saved settings before updating.")
        candidate = prepare_settings(self.saved, payload.changes, reset_keys=payload.reset_keys)
        self.saved.check_current()
        active, pending = self._prepare(candidate)
        self.saved.check_current()
        write_private(candidate.root_config_path, candidate._source, replace=True)
        return active, candidate, pending

    def _reload(self):
        candidate = CoreConfig.load(self.active.root)
        if candidate._source is None:
            raise ConfigError("Restore core.toml before reloading.")
        active, pending = self._prepare(candidate)
        return active, candidate, pending

    def snapshot(self) -> dict:
        return {
            "values": self.active.public(),
            "source": self.saved._source.decode("utf-8"),
            "restart_required": self.pending,
        }

    async def execute(self, command: str, payload: rpc.Request, configure) -> dict:
        async with self._lock:
            if command == "reload":
                self.active, self.saved, self.pending = await asyncio.to_thread(self._reload)
                configure(self.active)
            elif command == "update":
                self.active, self.saved, self.pending = await asyncio.to_thread(self._update, payload)
                configure(self.active)
            elif command == "reserve":
                await asyncio.to_thread(reserve_workspace_path, self.active, payload.value)
                return {}
            return self.snapshot()
