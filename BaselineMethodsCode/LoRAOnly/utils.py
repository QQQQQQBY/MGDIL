import os
import random
import numpy as np
import torch
import logging
from typing import List, Dict
import json
from transformers.utils import logging as hf_logging

logger = logging.getLogger("onlyfinetune")

def _is_distributed():
    """
    Check if the current process is distributed.
    """
    return os.environ.get("LOCAL_RANK") is not None


def _local_rank():
    """
    Get the local rank of the current process.
    """
    return int(os.environ.get("LOCAL_RANK", "0"))


def is_main_process():
    """
    Check if the current process is the main process.
    """
    return (not _is_distributed()) or _local_rank() == 0


def get_seed_dir(seed: int, output_dir: str) -> str:
    """
    Get the directory for the current seed.
    """
    return os.path.join(output_dir, f"seed_{seed}")


def get_trainer_dir(seed: int, output_dir: str) -> str:
    """
    Get the directory for the current trainer.
    """
    return os.path.join(get_seed_dir(seed, output_dir), "trainer_ckpt")


def get_best_model_dir(seed: int, output_dir: str) -> str:
    """
    Get the directory for the best model.
    """
    return os.path.join(get_seed_dir(seed, output_dir), "best_model")


def get_test_samples_path(seed: int, output_dir: str) -> str:
    """
    Get the path for the test samples.
    """
    return os.path.join(get_seed_dir(seed, output_dir), "test_samples.json")


def get_test_info_path(seed: int, output_dir: str) -> str:
    """
    Get the path for the test info.
    """
    return os.path.join(get_seed_dir(seed, output_dir), "test_info.json")


def get_test_results_path(seed: int, output_dir: str) -> str:
    """
    Get the path for the test results.
    """
    return os.path.join(get_seed_dir(seed, output_dir), "test_results.json")

def setup_logging(output_dir: str, log_file: str):
    # 1. Create output directory
    os.makedirs(output_dir, exist_ok=True)
    # 2. Set up logging
    handlers = (
        [logging.FileHandler(log_file, mode="a", encoding="utf-8")]
        if is_main_process()
        else [logging.NullHandler()]
    )

    logging.basicConfig(
        level=logging.INFO if is_main_process() else logging.ERROR,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        handlers=handlers,
        force=True,
    )

    if is_main_process():
        hf_logging.set_verbosity_info()
    else:
        hf_logging.set_verbosity_error()


def set_seed(seed: int):
    random.seed(seed)
    np.random.seed(seed)
    torch.manual_seed(seed)
    if torch.cuda.is_available():
        torch.cuda.manual_seed_all(seed)

    # stronger reproducibility
    if torch.backends.cudnn.is_available():
        torch.backends.cudnn.deterministic = True
        torch.backends.cudnn.benchmark = False


def load_jsonl(file_path: str) -> List[Dict]:
    samples = []
    with open(file_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                samples.append(json.loads(line))
            except json.JSONDecodeError as e:
                logger.warning(f"Skipping invalid JSON line: {e}")
    return samples


def safe_int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default