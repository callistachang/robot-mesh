"""A stand-in for a JetBot, with the same calls we would use on the real one."""

from dataclasses import dataclass, field

# Repeats, so every demo shows the same values on both sides of the threshold.
READINGS = [25.5, 27.0, 28.5, 30.0, 31.5, 30.0, 28.5, 27.0]


@dataclass
class Motor:
    value: float = 0.0  # -1.0 full reverse to 1.0 full forward


@dataclass
class FakeJetBot:
    left_motor: Motor = field(default_factory=Motor)
    right_motor: Motor = field(default_factory=Motor)
    readings_taken: int = 0

    def forward(self, speed: float = 1.0) -> None:
        self.left_motor.value = speed
        self.right_motor.value = speed

    def stop(self) -> None:
        self.left_motor.value = 0.0
        self.right_motor.value = 0.0

    def read_sensor(self) -> float:
        reading = READINGS[self.readings_taken % len(READINGS)]
        self.readings_taken += 1
        return reading
