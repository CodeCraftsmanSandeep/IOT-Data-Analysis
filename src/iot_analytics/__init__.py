"""Out-of-core IoT time-series generation, batch analytics, and stream replay."""

from iot_analytics.batch import run_batch_analysis
from iot_analytics.generation import generate_readings
from iot_analytics.streaming import run_streaming_simulation

__version__ = "1.0.0"

__all__ = [
    "__version__",
    "generate_readings",
    "run_batch_analysis",
    "run_streaming_simulation",
]
