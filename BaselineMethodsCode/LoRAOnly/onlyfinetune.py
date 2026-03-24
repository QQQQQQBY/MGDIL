# nohup python BaselineMethodsCode/LoRAOnly/onlyfinetune.py >BaselineMethodsCode/LoRAOnly/Log/onlyfinetune.log 2>&1 &

# torchrun --standalone --nnodes=1 --nproc-per-node=0 --rdzv-backend=c10d --rdzv-endpoint=localhost:0 
import os
os.environ["CUDA_VISIBLE_DEVICES"] = "1"
os.environ["TRANSFORMERS_NO_TQDM"] = "0"
import json
import torch
import random
import logging
import numpy as np

from transformers.utils import logging as hf_logging
from peft import LoraConfig, get_peft_model, PeftModel, TaskType
from datasets import Dataset
from utils import _is_distributed, is_main_process, get_best_model_dir, setup_logging, get_test_samples_path, get_test_info_path, get_test_results_path
from train import train
from test import test_model

# -----------------------------------------------------------------------------
# Configuration
# -----------------------------------------------------------------------------
BASE_MODEL_PATH = "Qwen1.5BInstruct/Qwen2.5-1.5B-Instruct"
TRAIN_DATA_PATH = "ProcessedDataset/FilteredMetaSumm/MergedTrainTest/train.jsonl"
TEST_DATA_PATH = "ProcessedDataset/FilteredMetaSumm/MergedTrainTest/test.jsonl"
OUTPUT_DIR = "LoRAModelCheckPoint/Qwen2.5-1.5B-LoRA-OnlyFineTuned"


SEEDS = [42, 43, 44, 45, 46]
DATA_SPLIT_SEED = 2024   # keep val/test split fixed across all training seeds
LOG_FILE = os.path.join(OUTPUT_DIR, "train_valid_test_all_seeds.log")

# Training hyperparameters
BATCH_SIZE = 8
GRADIENT_ACCUMULATION_STEPS = 4
LEARNING_RATE = 2e-4
NUM_EPOCHS = 2
MAX_LENGTH = 2048
TEST_BATCH_SIZE = 8

# LoRA config

# -----------------------------------------------------------------------------
# Main
# -----------------------------------------------------------------------------
if __name__ == "__main__":
    # 1. Set up logging
    setup_logging(OUTPUT_DIR, LOG_FILE)
    logger = logging.getLogger(__name__)
    # 2. Log information
    if is_main_process():
        logger.info(f"Shared log file: {LOG_FILE}")
        logger.info(f"Seeds: {SEEDS}")
        logger.info(f"Fixed DATA_SPLIT_SEED: {DATA_SPLIT_SEED}")

    # 3. Initialize seed results
    seed_results = []
    # 4. Train models for each seed
    for seed in SEEDS:
        # 4.1. Train model
        train(seed, OUTPUT_DIR, BASE_MODEL_PATH, TRAIN_DATA_PATH, TEST_DATA_PATH, NUM_EPOCHS, BATCH_SIZE, GRADIENT_ACCUMULATION_STEPS, LEARNING_RATE, MAX_LENGTH)
        # 4.2. Wait for all processes to finish training
        if _is_distributed() and torch.distributed.is_initialized():
            torch.distributed.barrier()
        # 4.3. Test model
        if is_main_process():
            logger.info(f"Running test for seed {seed} ...")
            result = test_model(seed=seed, output_dir=OUTPUT_DIR, model_path=get_best_model_dir(seed, OUTPUT_DIR), base_model_path=BASE_MODEL_PATH, max_length=MAX_LENGTH, batch_size=TEST_BATCH_SIZE)
            # 4.4. Append result to seed results
            seed_results.append(result)

        if _is_distributed() and torch.distributed.is_initialized():
            torch.distributed.barrier()

    if is_main_process() and seed_results:
        accuracies = np.array([r["accuracy"] for r in seed_results], dtype=np.float64)

        summary = {
            "seeds": SEEDS,
            "accuracy_mean": float(accuracies.mean()),
            "accuracy_std": float(accuracies.std(ddof=1)) if len(accuracies) > 1 else 0.0,
        }

        if all(r["macro_f1"] is not None for r in seed_results):
            macro_f1s = np.array([r["macro_f1"] for r in seed_results], dtype=np.float64)
            macro_ps = np.array([r["macro_precision"] for r in seed_results], dtype=np.float64)
            macro_rs = np.array([r["macro_recall"] for r in seed_results], dtype=np.float64)

            summary.update({
                "macro_precision_mean": float(macro_ps.mean()),
                "macro_precision_std": float(macro_ps.std(ddof=1)) if len(macro_ps) > 1 else 0.0,
                "macro_recall_mean": float(macro_rs.mean()),
                "macro_recall_std": float(macro_rs.std(ddof=1)) if len(macro_rs) > 1 else 0.0,
                "macro_f1_mean": float(macro_f1s.mean()),
                "macro_f1_std": float(macro_f1s.std(ddof=1)) if len(macro_f1s) > 1 else 0.0,
            })

        # Summarize by domain (across seeds: mean ± std); depends on the by_domain returned by test_model
        domain_keys = set()
        for r in seed_results:
            bd = r.get("by_domain") or {}
            domain_keys.update(bd.keys())

        by_domain_summary = {}
        for dk in sorted(domain_keys, key=lambda x: int(x) if str(x).isdigit() else 0):
            acc_list, mp_list, mr_list, mf_list = [], [], [], []
            num_samples = None
            domain_id_int = int(dk) if str(dk).isdigit() else dk
            for r in seed_results:
                row = (r.get("by_domain") or {}).get(dk)
                if not row:
                    continue
                acc_list.append(float(row["accuracy"]))
                mp_list.append(float(row["macro_precision"]))
                mr_list.append(float(row["macro_recall"]))
                mf_list.append(float(row["macro_f1"]))
                if num_samples is None:
                    num_samples = int(row.get("num_samples", 0))

            if not acc_list:
                continue

            acc_arr = np.array(acc_list, dtype=np.float64)
            mp_arr = np.array(mp_list, dtype=np.float64)
            mr_arr = np.array(mr_list, dtype=np.float64)
            mf_arr = np.array(mf_list, dtype=np.float64)
            n = len(acc_arr)

            by_domain_summary[str(dk)] = {
                "domain_id": domain_id_int,
                "num_samples_per_eval": num_samples,
                "num_seeds": n,
                "accuracy_mean": float(acc_arr.mean()),
                "accuracy_std": float(acc_arr.std(ddof=1)) if n > 1 else 0.0,
                "macro_precision_mean": float(mp_arr.mean()),
                "macro_precision_std": float(mp_arr.std(ddof=1)) if n > 1 else 0.0,
                "macro_recall_mean": float(mr_arr.mean()),
                "macro_recall_std": float(mr_arr.std(ddof=1)) if n > 1 else 0.0,
                "macro_f1_mean": float(mf_arr.mean()),
                "macro_f1_std": float(mf_arr.std(ddof=1)) if n > 1 else 0.0,
            }

        if by_domain_summary:
            summary["by_domain"] = by_domain_summary

        summary_path = os.path.join(OUTPUT_DIR, "seed_summary.json")
        with open(summary_path, "w", encoding="utf-8") as f:
            json.dump(summary, f, indent=2, ensure_ascii=False)

        logger.info("=" * 80)
        logger.info("Seed summary (overall)")
        logger.info(json.dumps({k: v for k, v in summary.items() if k != "by_domain"}, indent=2, ensure_ascii=False))
        if summary.get("by_domain"):
            logger.info("Seed summary (by domain)")
            logger.info(json.dumps(summary["by_domain"], indent=2, ensure_ascii=False))
        logger.info(f"Summary saved to: {summary_path}")
        logger.info("=" * 80)