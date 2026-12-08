class ConfigurationError(ValueError):
    """A safe, path-addressable declarative configuration error."""

    def __init__(self, code: str, message: str, *, path: str = "") -> None:
        super().__init__(message)
        self.code = code
        self.path = path
