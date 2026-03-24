# Run Background Commands
# Value + Text
# nohup python MGDILMethodsCode/main_lora.py --train_data_path "ProcessedDataset/FilteredMetaSumm/MergedTrainTest/train.jsonl" --test_data_path "ProcessedDataset/FilteredMetaSumm/MergedTrainTest/test.jsonl" --output_dir "ModelCheckpoint/Qwen2.5-1.5B-LoRA-Multitask" --logging_path "MGDILMethodsCode/Log/Qwen2.5-1.5B-LoRA-Multitask.log" > MGDILMethodsCode/Log/Qwen2.5-1.5B-LoRA-Multitask.log 2>&1 &


import os
import sys
os.environ["CUDA_VISIBLE_DEVICES"] = "0"

import torch
import random
import numpy as np
import logging
import argparse
import json

# Constructed Functions and Classes
import utils
import model

from train import train_model
from test import test_model

if __name__ == "__main__":
    # Set various parameters and configurations
    ap = argparse.ArgumentParser()

    # Dataset paths
    ap.add_argument("--train_data_path", type=str, default="ProcessedDataset/FilteredMetaSumm/MergedTrainTest/train.jsonl")
    ap.add_argument("--test_data_path", type=str, default="ProcessedDataset/FilteredMetaSumm/MergedTrainTest/test.jsonl") 
    ap.add_argument("--validation_split", type=float, default=0.2)
    ap.add_argument("--per_device_train_batch_size", type=int, default=8)
    ap.add_argument("--per_device_eval_batch_size", type=int, default=8)
    ap.add_argument("--max_length", type=int, default=2048)

    # Model paths
    ap.add_argument("--model_path", type=str, default="Qwen1.5BInstruct/Qwen2.5-1.5B-Instruct")
    ap.add_argument("--output_dir", type=str, default="ModelCheckpoint/Qwen2.5-1.5B-LoRA-Multitask")
    # ap.add_argument("--resume_from_checkpoint", type=str, default="ModelCheckpoint/Qwen2.5-1.5B-LoRA-Multitask/checkpoint-1900", help="output_dir/checkpoint-xxx or output_dir/best_model")

    # logging
    ap.add_argument("--logging_path", type=str, default="MGDILMethodsCode/Log/Qwen2.5-1.5B-LoRA-Multitask.log")

    # Training parameters
    ap.add_argument("--num_train_epochs", type=int, default=1)
    ap.add_argument("--learning_rate", type=float, default=1e-4)
    ap.add_argument("--gradient_accumulation_steps", type=int, default=1)
    ap.add_argument("--logging_steps", type=int, default=10)
    ap.add_argument("--save_steps", type=int, default=100)
    ap.add_argument("--eval_steps", type=int, default=100)
    ap.add_argument("--eval_strategy", type=str, default="steps")
    ap.add_argument("--save_strategy", type=str, default="steps")
    ap.add_argument("--load_best_model_at_end", type=bool, default=True)
    ap.add_argument("--metric_for_best_model", type=str, default="eval_accuracy")

    # LoRA parameters
    ap.add_argument("--lora_r", type=int, default=8)
    ap.add_argument("--lora_alpha", type=int, default=32)
    ap.add_argument("--lora_dropout", type=float, default=0.05)
    ap.add_argument("--lora_target_modules", type=list, default=["q_proj", "k_proj", "v_proj", "o_proj"])

    # Training parameters
    ap.add_argument("--seed", type=int, default=42)

    # Multi-task / Domain Adversarial Hyperparameters (Domain Invariant Features)
    ap.add_argument("--num_classes", type=int, default=2, help="class number")
    ap.add_argument("--grl_lambda", type=float, default=1.0, help="GRL gradient reversal strength upper bound, linearly increase from 0 to this value during training")
    ap.add_argument("--lambda_domain", type=float, default=0.2, help="domain loss weight, recommended 0.1~0.5")
    ap.add_argument("--lambda_contrast", type=float, default=0.8, help="contrastive loss weight")
    ap.add_argument("--lambda_cls", type=float, default=1.0, help="class classification loss weight")
    ap.add_argument("--lambda_lm", type=float, default=0.1, help="language model loss weight")
    ap.add_argument("--temperature", type=float, default=0.07, help="SupCon temperature")
    ap.add_argument("--proj_dim", type=int, default=256, help="contrastive projection head output dimension")

    args = ap.parse_args()

    seed_list = list(range(args.seed, args.seed + 5))
    seed_results = []

    # 1. Set environment variables
    os.environ.setdefault("PYTORCH_CUDA_ALLOC_CONF", "expandable_segments:True")

    for seed in seed_list:
        # run_output_dir = os.path.join(args.output_dir, f"seed_{seed}")
        run_output_dir = args.output_dir
        run_logging_path = os.path.join(
            os.path.dirname(args.logging_path),
            f"{os.path.splitext(os.path.basename(args.logging_path))[0]}_seed_{seed}.log",
        )

        # 2. Set logging
        log_dir = os.path.dirname(run_logging_path)
        if log_dir:
            os.makedirs(log_dir, exist_ok=True)
        logging.basicConfig(filename=run_logging_path, level=logging.INFO, force=True)
        logger = logging.getLogger(__name__)
        logger.info(f"Logging to {run_logging_path} (seed={seed})")

        # 3. Set random seed
        random.seed(seed)
        np.random.seed(seed)
        torch.manual_seed(seed)
        if torch.cuda.is_available():
            torch.cuda.manual_seed_all(seed)

        # 4. Update per-seed args
        args.seed = seed
        args.output_dir = run_output_dir
        args.logging_path = run_logging_path
        os.makedirs(args.output_dir, exist_ok=True)

        # 5. Load data
        train_dataset, val_dataset, test_dataset, num_domains = utils.prepare_datasets(args, logger)
        args.num_domains = num_domains

        # 6. Set model and tokenizer
        base_model, tokenizer = utils.setup_model_and_tokenizer(args, logger)

        train_dataset = train_dataset.map(
        lambda x: utils.preprocess_function(x, tokenizer, args.max_length, logger, is_test=True),
        batched=True,
        remove_columns=train_dataset.column_names,
        )

        val_dataset = val_dataset.map(
            lambda x: utils.preprocess_function(x, tokenizer, args.max_length, logger, is_test=True),
            batched=True,
            remove_columns=val_dataset.column_names,
        )
        
        test_dataset = test_dataset.map(
            lambda x: utils.preprocess_function(x, tokenizer, args.max_length, logger, is_test=True),
            batched=True,
            remove_columns=test_dataset.column_names,
        )
        

        # 7. Train model
        train_model(args, base_model, num_domains, tokenizer, train_dataset, val_dataset, logger)

        # 8. Test model
        test_result = test_model(args, test_dataset=test_dataset, logger=logger)
        seed_results.append(test_result)

    # 9. Summary across seeds
    if seed_results:
        metrics = ["accuracy", "macro_f1", "macro_precision", "macro_recall"]
        summary = {}
        logger = logging.getLogger(__name__)
        logger.info("=" * 80)
        logger.info(f"Seed summary ({seed_list[0]}-{seed_list[-1]}):")
        for metric in metrics:
            values = np.array([r[metric] for r in seed_results], dtype=np.float64)
            mean = float(values.mean())
            std = float(values.std(ddof=1)) if len(values) > 1 else 0.0
            summary[metric] = {"mean": mean, "std": std}
            logger.info(f"{metric}: mean={mean:.4f}, std={std:.4f}")

        summary_path = os.path.join(args.output_dir, "seed_summary.json")
        with open(summary_path, "w", encoding="utf-8") as f:
            json.dump(summary, f, indent=2, ensure_ascii=False)
        logger.info(f"Seed summary saved to: {summary_path}")