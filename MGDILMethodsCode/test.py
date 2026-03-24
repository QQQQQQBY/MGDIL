import os
import json
from typing import Optional, List
import torch
from torch.utils.data import DataLoader
from transformers import AutoModelForCausalLM, AutoTokenizer, DataCollatorForSeq2Seq
from datasets import Dataset
from collections import defaultdict
from tqdm import tqdm
from model import MultiTaskWrapper
from transformers.trainer_callback import TrainerCallback
import logging
from sklearn.metrics import accuracy_score, precision_recall_fscore_support, confusion_matrix
import numpy as np
from peft import LoraConfig, TaskType, get_peft_model
from utils import caculate_metrics
# Module-level logger, will be written to the same log file as main
logger = logging.getLogger(__name__)


class LoggingCallback(TrainerCallback):
    """Write the metrics of Trainer's on_log to the log file, for training process to be logged."""

    def on_log(self, args, state, control, logs=None, **kwargs):
        if logs:
            parts = []
            for k, v in sorted(logs.items()):
                parts.append(f"{k}: {v:.6f}" if isinstance(v, float) else f"{k}: {v}")
            logger.info(" | ".join(parts))


def test_model(args, model_path: Optional[str] = None,
               test_dataset: Optional[Dataset] = None,
               logger: Optional[logging.Logger] = None):
    """Test model, automatically load the best model (load from the state_dict of MultiTaskWrapper)"""
    logger.info("=" * 80)
    logger.info("Start testing model...")
    logger.info("=" * 80)

    # 1. Model path
    if model_path is None:
        model_path = os.path.join(args.output_dir, "best_model")

    # 2. Load tokenizer（use the tokenizer in best_model, if not found, use the tokenizer in base model）
    try:
        tokenizer = AutoTokenizer.from_pretrained(model_path, trust_remote_code=True)
        logger.info(f"Load tokenizer from {model_path}")
    except Exception:
        tokenizer = AutoTokenizer.from_pretrained(args.model_path, trust_remote_code=True)
        logger.info(f"Load tokenizer from {args.model_path} (tokenizer not found in best_model)")

    if tokenizer.pad_token is None:
        tokenizer.pad_token = tokenizer.eos_token
        tokenizer.pad_token_id = tokenizer.eos_token_id
    

    # 3. Load model
    logger.info(f"Load model from {model_path}")
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")

    base_model = AutoModelForCausalLM.from_pretrained(
        args.model_path,
        torch_dtype=torch.float16 if torch.cuda.is_available() else torch.float32,
        device_map=None,          # here we do not use auto, we manually .to(device)
        trust_remote_code=True,
    )
    base_model.config.use_cache = False
    base_model.config.output_hidden_states = True

    # 4. Load LoRA configuration
    lora_config = LoraConfig(
        task_type=TaskType.CAUSAL_LM,
        r=args.lora_r,
        lora_alpha=args.lora_alpha,
        lora_dropout=args.lora_dropout,
        target_modules=args.lora_target_modules,
        bias="none",
    )
    base_model = get_peft_model(base_model, lora_config)

    # 5. Load MultiTaskWrapper
    model = MultiTaskWrapper(base_model, args)

    # 6. Load the state_dict of MultiTaskWrapper
    weights_path = os.path.join(model_path, "pytorch_model.bin")
    if not os.path.exists(weights_path):
        raise RuntimeError(f"pytorch_model.bin not found in {model_path}, please confirm the save_model method.")
    logger.info(f"Load model weights from {weights_path}")
    state_dict = torch.load(weights_path, map_location="cpu", weights_only=False)
    missing, unexpected = model.load_state_dict(state_dict, strict=False)
    if missing:
        logger.warning(f"load_state_dict missing parameters: {missing}")
    if unexpected:
        logger.warning(f"load_state_dict unexpected parameters: {unexpected}")
    model.to(device)
    # ensure wrapper internal head device is consistent with current device
    if hasattr(model, "_head_device"):
        model._head_device = device
    model.eval()

    # 7. DataCollator: correct the wrong writing of Seq2Seq
    def multitask_collator(features):
        batch = DataCollatorForSeq2Seq(
            tokenizer=tokenizer,
            model=model,
            label_pad_token_id=-100,
            pad_to_multiple_of=8 if torch.cuda.is_available() else None,
        )(features)
        batch["domain_id"] = torch.tensor([f["domain_id"] for f in features], dtype=torch.long)
        batch["class_id"] = torch.tensor([f["class_id"] for f in features], dtype=torch.long)
        return batch

    # 8. DataLoader
    eval_bs = getattr(args, "eval_batch_size", getattr(args, "per_device_eval_batch_size", 8))
    eval_dataloader = DataLoader(
        test_dataset,
        batch_size=eval_bs,
        collate_fn=multitask_collator,
        shuffle=False,
        pin_memory=False,
        num_workers=0,
    )

    # 9. Predict
    logger.info("Start predicting...")
    predictions = []
    true_labels = []
    domain_ids = []

    with torch.no_grad():
        for batch in tqdm(eval_dataloader, desc="Testing progress"):
            device_batch = {}
            for k, v in batch.items():
                if isinstance(v, torch.Tensor):
                    device_batch[k] = v.to(device)
                else:
                    device_batch[k] = v

            # 10. MultiTaskWrapper forward convention: return (outputs, extra)
            outputs, extra = model(**device_batch)
            # 10.1 Get class logits
            class_logits = extra["class_logits"]  # [B, num_classes]
            batch_predictions = torch.argmax(class_logits, dim=-1).cpu().numpy().tolist()
            predictions.extend(batch_predictions)
            # 10.2 Get true labels
            batch_labels = device_batch["class_id"].cpu().numpy().tolist()
            true_labels.extend(batch_labels)
            # 10.3 Get domain ids
            domain_ids.extend(device_batch["domain_id"].cpu().numpy().tolist())

    # 11. Calculate evaluation metrics
    logger.info("Calculate evaluation metrics...")

    accuracy, precision, recall, f1, macro_precision, macro_recall, macro_f1 = caculate_metrics(true_labels, predictions)

    cm = confusion_matrix(true_labels, predictions)
    if cm.size == 4:
        tn, fp, fn, tp = cm.ravel()
    else:
        tn, fp, fn, tp = 0, 0, 0, 0

    logger.info("\n" + "=" * 80)
    logger.info("Overall test results:")
    logger.info("=" * 80)
    logger.info(f"Total samples: {len(true_labels)}")
    logger.info(f"Accuracy: {accuracy:.4f}")
    logger.info(f"Macro F1: {macro_f1:.4f}")
    logger.info(f"Macro Precision: {macro_precision:.4f}")
    logger.info(f"Macro Recall:    {macro_recall:.4f}")
    logger.info("=" * 80)
    logger.info(f"Precision: {precision}")
    logger.info(f"Recall: {recall}")
    logger.info(f"F1: {f1}")
    logger.info("=" * 80)
    logger.info(f"Confusion matrix: TN={tn}, FP={fp}, FN={fn}, TP={tp}")

    logger.info(f"\n{'=' * 80}")
    logger.info("Performance results by domain_id:")
    logger.info("=" * 80)

    
    # 12. Calculate evaluation metrics by domain_id
    domain_results = {}

    for domain_id in sorted(set(domain_ids)):
        domain_preds = [pred for pred, domain in zip(predictions, domain_ids) if domain == domain_id]
        domain_labels = [label for label, domain in zip(true_labels, domain_ids) if domain == domain_id]

        domain_accuracy, domain_precision, domain_recall, domain_f1, domain_macro_precision, domain_macro_recall, domain_macro_f1 = caculate_metrics(domain_labels, domain_preds)

        domain_cm = confusion_matrix(domain_labels, domain_preds)
        if domain_cm.size == 4:
            domain_tn, domain_fp, domain_fn, domain_tp = domain_cm.ravel()
        else:
            domain_tn, domain_fp, domain_fn, domain_tp = 0, 0, 0, 0

        domain_results[str(domain_id)] = {
            "domain_id": int(domain_id),
            "num_samples": len(domain_labels),
            "accuracy": float(domain_accuracy),
            "domain_macro_f1": float(domain_macro_f1),
            "domain_macro_precision": float(domain_macro_precision),
            "domain_macro_recall": float(domain_macro_recall),
            "domain_precision": domain_precision.tolist(),
            "domain_recall": domain_recall.tolist(),
            "domain_f1": domain_f1.tolist(),
            "confusion_matrix": {
                "tn": int(domain_tn), "fp": int(domain_fp),
                "fn": int(domain_fn), "tp": int(domain_tp),
            },
        }

        logger.info(f"\nDomain ID {domain_id}:")
        logger.info(f"  Samples: {len(domain_labels)}")
        logger.info(f"  Accuracy: {domain_accuracy:.4f}")
        logger.info(f"  Domain Macro Precision: {domain_macro_precision:.4f}")
        logger.info(f"  Domain Macro Recall:    {domain_macro_recall:.4f}")
        logger.info(f"  Domain Macro F1: {domain_macro_f1:.4f}")
        logger.info(f"  Domain Precision: {domain_precision}")
        logger.info(f"  Domain Recall: {domain_recall}")
        logger.info(f"  Domain F1: {domain_f1}")
        logger.info("=" * 80)
        logger.info(f"  Confusion matrix: TN={domain_tn}, FP={domain_fp}, FN={domain_fn}, TP={domain_tp}")

    results = {
        "overall": {
            "accuracy": float(accuracy),
            "macro_f1": float(macro_f1),
            "macro_precision": float(macro_precision),
            "macro_recall": float(macro_recall),
            "precision": precision.tolist(),
            "recall": recall.tolist(),
            "f1": f1.tolist(),
            "confusion_matrix": {
                "tn": int(tn), "fp": int(fp), "fn": int(fn), "tp": int(tp),
            },
            "total_samples": len(true_labels),
        },
        "by_domain": domain_results,
    }

    # 13. Save results
    with open(os.path.join(args.output_dir, "test_results.json"), 'w', encoding='utf-8') as f:
        json.dump(results, f, indent=2, ensure_ascii=False)
    logger.info(f"\nTest results saved to: {os.path.join(args.output_dir, 'test_results.json')}")

    logger.info("=" * 80)
    logger.info("Testing completed!")
    return {"accuracy": float(accuracy),
            "macro_f1": float(macro_f1),
            "macro_precision": float(macro_precision),
            "macro_recall": float(macro_recall)}