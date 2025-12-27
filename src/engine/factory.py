from src.engine.base import BaseProtocolEngine
from typing import Dict, Type


class EngineFactory:
    """
    Maps URI schemas to specific Protocol Engine classes
    """

    _registry: Dict[str, Type[BaseProtocolEngine]] = {}

    @classmethod
    def register(cls, scheme: str, engine_class: Type[BaseProtocolEngine]):
        cls._registry[scheme] = engine_class

    @classmethod
    def get_engine(cls, url: str, reader, writer) -> BaseProtocolEngine:
        """
        Parses the URL scheme (e.g., 'mqtt://') and returns correct engine.
        """
        scheme = url.split("://")[0]
        if scheme not in cls._registry:
            raise ValueError(f"No engine registered for protocol: {scheme}")

        return cls._registry[scheme](reader, writer)
