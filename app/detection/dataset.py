"""Reproducible synthetic training data for the Isolation Forest."""
import numpy as np
import pandas as pd

FEATURES = ["pressure", "flow_rate", "temperature", "ph", "tank_level"]


def generate_training_data(n_normal: int = 6000, contamination: float = 0.02, seed: int = 42) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    normal = pd.DataFrame({
        "pressure": np.clip(rng.normal(58, 4.5, n_normal), 40, 78),
        "flow_rate": np.clip(rng.normal(55, 8, n_normal), 28, 78),
        "temperature": np.clip(rng.normal(24, 3, n_normal), 12, 36),
        "ph": np.clip(rng.normal(7.2, 0.2, n_normal), 6.6, 8.0),
        "tank_level": np.clip(rng.normal(65, 12, n_normal), 30, 95),
    })
    n_bad = max(1, int(n_normal * contamination))
    bad = pd.DataFrame({
        "pressure": rng.uniform(5, 35, n_bad),
        "flow_rate": rng.uniform(88, 150, n_bad),
        "temperature": rng.uniform(2, 45, n_bad),
        "ph": rng.choice([rng.uniform(4.5, 6.0), rng.uniform(9.0, 10.5)], n_bad),
        "tank_level": rng.uniform(2, 20, n_bad),
    })
    return pd.concat([normal, bad], ignore_index=True)[FEATURES]
