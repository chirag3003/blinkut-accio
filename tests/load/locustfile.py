"""Loads the customers of the chosen scenario. Start it with run.py, not alone."""

import importlib
import warnings

warnings.filterwarnings("ignore", category=DeprecationWarning, module="locust")

from locust.shape import LoadTestShape
from locust.user import User

from common.runtime import current

_module = importlib.import_module(f"scenarios.{current.settings['scenario'].replace('-', '_')}.customers")
# Locust looks for its classes in this file.
globals().update({
    name: value for name, value in vars(_module).items()
    if isinstance(value, type) and issubclass(value, (User, LoadTestShape)) and value.__module__ == _module.__name__
})
