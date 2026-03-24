from utils import set_seed, get_test_info_path, get_test_results_path, safe_int
from datasets import Dataset
from transformers import AutoTokenizer, AutoModelForCausalLM
from peft import PeftModel
from preprocess import preprocess_function
import torch
import os
import json
import gc
import numpy as np
from typing import Optional, List
import logging
from transformers import DataCollatorForSeq2Seq
from tqdm import tqdm
logger = logging.getLogger(__name__)

def test_model(
    seed: int,
    output_dir: str,
    model_path: str,
    base_model_path: str,
    max_length: int,
    batch_size: int,
    test_dataset: Optional[Dataset] = None,
    test_samples_list: Optional[List] = None,
):
    """
    Test the model for the given seed.
    """
    # 1. Set seed
    set_seed(seed)
    # 2. Get directories
    logger.info("=" * 80)
    logger.info(f"Starting evaluation for seed {seed}")
    logger.info("=" * 80)

    if not os.path.exists(model_path):
        raise RuntimeError(f"Model path does not exist: {model_path}")

    # 3. Setup tokenizer
    tokenizer = AutoTokenizer.from_pretrained(base_model_path, trust_remote_code=True)
    if tokenizer.pad_token is None:
        tokenizer.pad_token = tokenizer.eos_token
        tokenizer.pad_token_id = tokenizer.eos_token_id
    # Decoder-only generation should left padding, avoid the impact of padding on the prompt position encoding/attention.
    tokenizer.padding_side = "left"

    # 4. Setup base model
    logger.info(f"Loading base model: {base_model_path}")
    base_model = AutoModelForCausalLM.from_pretrained(
        base_model_path,
        torch_dtype=torch.float16 if torch.cuda.is_available() else torch.float32,
        device_map={"": 0} if torch.cuda.is_available() else None,
        trust_remote_code=True,
    )

    # 5. Setup LoRA weights
    logger.info(f"Loading LoRA weights: {model_path}")
    model = PeftModel.from_pretrained(base_model, model_path)
    model.eval()

    # 6. Load test samples
    if test_dataset is None or test_samples_list is None:
        test_info_file = get_test_info_path(seed, output_dir)
        if not os.path.exists(test_info_file):
            raise RuntimeError(f"test_info.json not found for seed {seed}: {test_info_file}")

        with open(test_info_file, "r", encoding="utf-8") as f:
            test_info = json.load(f)

        test_samples_file = test_info["test_samples_file"]
        if not os.path.exists(test_samples_file):
            raise RuntimeError(f"test_samples file not found: {test_samples_file}")

        with open(test_samples_file, "r", encoding="utf-8") as f:
            test_samples_list = json.load(f)

        test_dataset = Dataset.from_list(test_samples_list)

    original_test_samples = test_samples_list

    test_dataset_for_gen = test_dataset.map(
        lambda x: preprocess_function(x, tokenizer, max_length, is_test=True),
        batched=True,
        remove_columns=test_dataset.column_names,
    )

    predictions = []
    true_labels = []
    domain_ids = []
    domain_results = {}

    device = next(model.parameters()).device

    gen_collator = DataCollatorForSeq2Seq(
        tokenizer=tokenizer,
        model=model,
        label_pad_token_id=-100,
        pad_to_multiple_of=8 if torch.cuda.is_available() else None,
    )

    logger.info("Running inference...")
    num_samples = len(test_dataset_for_gen)
    sample_offset = 0

    with torch.no_grad():
        for start in tqdm(range(0, num_samples, batch_size)):
            end = min(start + batch_size, num_samples)
            sliced = test_dataset_for_gen[start:end]
            batch_features = [
                {k: sliced[k][i] for k in sliced.keys()}
                for i in range(end - start)
            ]

            batch_tensors = gen_collator(batch_features)
            input_ids = batch_tensors["input_ids"].to(device)
            attention_mask = batch_tensors["attention_mask"].to(device)

            outputs = model.generate(
                input_ids=input_ids,
                attention_mask=attention_mask,
                max_new_tokens=50,
                do_sample=False,
                pad_token_id=tokenizer.pad_token_id,
                eos_token_id=tokenizer.eos_token_id,
            )

            batch_size = input_ids.size(0)
            for i in range(batch_size):
                input_len = int(attention_mask[i].sum().item())
                generated_ids = outputs[i][input_len:]
                generated_text = tokenizer.decode(
                    generated_ids, skip_special_tokens=True
                ).strip().lower()

                if "bot" in generated_text:
                    pred = 1
                elif "human" in generated_text:
                    pred = 0
                else:
                    pred = 0

                predictions.append(pred)

                sample = original_test_samples[sample_offset + i]
                true_labels.append(safe_int(sample["label"], 0))
                domain_ids.append(safe_int(sample.get("domain_id", 0), 0))

            sample_offset += batch_size

    logger.info("Computing metrics...")
    try:
        from sklearn.metrics import accuracy_score, precision_recall_fscore_support, confusion_matrix
        HAS_SKLEARN = True
    except ImportError:
        logger.warning("sklearn not installed; using basic metrics only.")
        HAS_SKLEARN = False

    if HAS_SKLEARN:
        from collections import defaultdict

        accuracy = accuracy_score(true_labels, predictions)
        precision, recall, f1, _ = precision_recall_fscore_support(
            true_labels, predictions, average=None, zero_division=0
        )
        macro_precision = float(np.mean(precision))
        macro_recall = float(np.mean(recall))
        macro_f1 = float(np.mean(f1))

        cm = confusion_matrix(true_labels, predictions)
        if cm.size == 4:
            tn, fp, fn, tp = cm.ravel()
        else:
            tn, fp, fn, tp = 0, 0, 0, 0

        logger.info(f"Seed {seed} - Total samples: {len(true_labels)}")
        logger.info(f"Seed {seed} - Accuracy: {accuracy:.4f}")
        logger.info(f"Seed {seed} - Macro Precision: {macro_precision:.4f}")
        logger.info(f"Seed {seed} - Macro Recall: {macro_recall:.4f}")
        logger.info(f"Seed {seed} - Macro F1: {macro_f1:.4f}")
        logger.info(f"Seed {seed} - Confusion: TP={tp}, FP={fp}, TN={tn}, FN={fn}")

        domain_stats = defaultdict(lambda: {"predictions": [], "true_labels": []})
        for pred, true_label, domain_id in zip(predictions, true_labels, domain_ids):
            domain_stats[domain_id]["predictions"].append(pred)
            domain_stats[domain_id]["true_labels"].append(true_label)

        domain_results = {}
        for domain_id in sorted(domain_stats.keys()):
            domain_preds = domain_stats[domain_id]["predictions"]
            domain_labels = domain_stats[domain_id]["true_labels"]
            if not domain_labels:
                continue

            domain_acc = accuracy_score(domain_labels, domain_preds)
            domain_precision, domain_recall, domain_f1, _ = precision_recall_fscore_support(
                domain_labels, domain_preds, average=None, zero_division=0
            )
            domain_macro_precision = float(np.mean(domain_precision))
            domain_macro_recall = float(np.mean(domain_recall))
            domain_macro_f1 = float(np.mean(domain_f1))

            domain_cm = confusion_matrix(domain_labels, domain_preds)
            if domain_cm.size == 4:
                domain_tn, domain_fp, domain_fn, domain_tp = domain_cm.ravel()
            else:
                domain_tn, domain_fp, domain_fn, domain_tp = 0, 0, 0, 0

            domain_results[str(domain_id)] = {
                "domain_id": int(domain_id),
                "num_samples": len(domain_labels),
                "accuracy": float(domain_acc),
                "precision": domain_precision.tolist(),
                "recall": domain_recall.tolist(),
                "f1": domain_f1.tolist(),
                "macro_precision": domain_macro_precision,
                "macro_recall": domain_macro_recall,
                "macro_f1": domain_macro_f1,
                "confusion_matrix": {
                    "tn": int(domain_tn),
                    "fp": int(domain_fp),
                    "fn": int(domain_fn),
                    "tp": int(domain_tp),
                },
            }

        results = {
            "seed": seed,
            "overall": {
                "accuracy": float(accuracy),
                "precision": precision.tolist(),
                "recall": recall.tolist(),
                "f1": f1.tolist(),
                "macro_precision": macro_precision,
                "macro_recall": macro_recall,
                "macro_f1": macro_f1,
                "confusion_matrix": {
                    "tn": int(tn),
                    "fp": int(fp),
                    "fn": int(fn),
                    "tp": int(tp),
                },
                "total_samples": len(true_labels),
            },
            "by_domain": domain_results,
        }

        results_file = get_test_results_path(seed, output_dir)
        with open(results_file, "w", encoding="utf-8") as f:
            json.dump(results, f, indent=2, ensure_ascii=False)

        logger.info(f"Results saved to: {results_file}")
    else:
        total = len(true_labels)
        correct = sum(1 for t, p in zip(true_labels, predictions) if t == p)
        accuracy = correct / total if total > 0 else 0.0
        macro_precision = None
        macro_recall = None
        macro_f1 = None
        logger.info(f"Accuracy: {accuracy:.4f} ({correct}/{total})")

    del model, base_model, tokenizer, test_dataset, test_dataset_for_gen
    gc.collect()
    if torch.cuda.is_available():
        torch.cuda.empty_cache()

    return {
        "seed": seed,
        "accuracy": float(accuracy),
        "macro_precision": macro_precision,
        "macro_recall": macro_recall,
        "macro_f1": macro_f1,
        "by_domain": domain_results,
    }
