"""A stand-in for a JetBot, with the same two calls we would use on the real one."""

import itertools
from dataclasses import dataclass, field

# Repeats, so every demo shows the same values on both sides of the threshold.
READINGS = (25.5, 27.0, 28.5, 30.0, 31.5, 30.0, 28.5, 27.0)


@dataclass
class Motor:
    value: float = 0.0  # -1.0 full reverse to 1.0 full forward


@dataclass
class FakeJetBot:
    readings: tuple[float, ...] = READINGS
    left_motor: Motor = field(default_factory=Motor)
    right_motor: Motor = field(default_factory=Motor)

    def __post_init__(self) -> None:
        self._readings = itertools.cycle(self.readings)

    def forward(self, speed: float = 1.0) -> None:
        self.left_motor.value = self.right_motor.value = speed

    def stop(self) -> None:
        self.left_motor.value = self.right_motor.value = 0.0

    def read_sensor(self) -> float:
        return next(self._readings)
