"""One coherent pair of saved and active settings per running service."""

import asyncio
from dataclasses import replace

from investorch.config import ConfigChangedError, ConfigError, CoreConfig, CoreSettings
from investorch.config_schema import BusinessConfig
from investorch.contracts import rpc
from investorch.maintenance.scope import reserve_workspace_path


class Settings:
    def __init__(self, config: CoreConfig):
        self._lock = asyncio.Lock()
        self.active = config
        self.saved = config
        self.pending: list[str] = []

    def _apply(self, saved: CoreConfig) -> None:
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
        self.active, self.saved, self.pending = active, saved, sorted(pending)

    def snapshot(self) -> dict:
        return {
            "values": self.active.public(),
            "source": self.saved._source.decode("utf-8"),
            "restart_required": self.pending,
        }

    async def execute(self, command: str, payload: rpc.Request, configure) -> dict:
        async with self._lock:
            if command == "reload":
                candidate = await asyncio.to_thread(CoreConfig.load, self.active.root)
                if candidate._source is None:
                    raise ConfigError("Restore core.toml before reloading.")
                self._apply(candidate)
                configure(self.active)
            elif command == "update":
                if payload.expected is not None and self.saved.revision != payload.expected:
                    raise ConfigChangedError("Configuration changed. Read the saved settings before updating.")
                writer = CoreSettings(self.saved, owns_lock=True)
                candidate = await asyncio.to_thread(writer.update_many, payload.changes, reset_keys=payload.reset_keys)
                self._apply(candidate)
                configure(self.active)
            elif command == "reserve":
                await asyncio.to_thread(reserve_workspace_path, self.active, payload.value, owns_lock=True)
                return {}
            return self.snapshot()
