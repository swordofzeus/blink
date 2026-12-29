from enum import Enum

class TrackingStrategy(Enum):
    """Enum for available tracking strategies."""
    KALMAN = "kalman"
    TEMPORAL = "temporal"

    @staticmethod
    def from_string(strategy: str):
        """Converts a string to a valid TrackingStrategy enum."""
        try:
            return TrackingStrategy(strategy.lower())
        except ValueError:
            raise ValueError(f"Unknown strategy: {strategy}. Available: {[s.value for s in TrackingStrategy]}")
