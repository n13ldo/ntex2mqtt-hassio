"""MQTT topic construction, ported from the original ``src/mqtt/topics.ts``."""

from __future__ import annotations


class Topics:
    def __init__(self, prefix: str) -> None:
        self.prefix = prefix

    def zone_base(self) -> str:
        return f"{self.prefix}/zone"

    def zone(self, slug: str) -> str:
        return f"{self.zone_base()}/{slug}"

    def area_base(self) -> str:
        return f"{self.prefix}/area"

    def area(self, slug: str) -> str:
        return f"{self.area_base()}/{slug}"

    def area_command(self, slug: str) -> str:
        return f"{self.area(slug)}/command"

    def log(self) -> str:
        return f"{self.prefix}/log"

    def power(self) -> str:
        return f"{self.prefix}/power"

    def status(self) -> str:
        return f"{self.prefix}/status"

    def config(self) -> str:
        return f"{self.prefix}/config"

    def text(self) -> str:
        return f"{self.prefix}/text"

    def datetime(self) -> str:
        return f"{self.prefix}/datetime"