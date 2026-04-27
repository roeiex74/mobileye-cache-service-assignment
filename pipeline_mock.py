# pipeline_mock.py
# DO NOT MODIFY THIS FILE
import hashlib
import numpy as np


def expensive_pipeline(clip_name: str) -> dict:
    """
    Deterministic mock of an expensive pipeline.
    Always returns the same result for the same clip_name.
    In production, this takes 2-5 minutes.
    """
    seed = int(hashlib.sha256(clip_name.encode()).hexdigest()[:8], 16)
    n_frames = (seed % 8) + 2  # 2-9 frames
    rng = np.random.default_rng()
    return {
        "clip_name": clip_name,
        "frame_data": [
            {
                "frame_id": i,
                "image": np.random.randint(0, 255, (256, 768, 3)),
                "speed": rng.uniform(0, 120), # random speed between 0 and 120
                "yaw_rate": rng.uniform(-5, 5), # random yaw rate between -5 and 5
            }
            for i in range(n_frames)
        ],
        "metadata": {
            "focal_length": rng.uniform(500, 2000),
            "camera_height": rng.uniform(1.0, 2.0),
            "pitch": rng.uniform(-2, 2),
            "yaw": rng.uniform(-2, 2),
            "roll": rng.uniform(-0.5, 0.5),
            "rotation_matrix": rng.uniform(-1.0, 1.0, (4, 4)),
        },
    }
