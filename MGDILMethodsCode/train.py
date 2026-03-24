import logging
import os
from typing import Any, Optional

import numpy as np
import torch
from tqdm import tqdm
from transformers import DataCollatorForSeq2Seq, Trainer, TrainingArguments
from transformers.trainer_callback import TrainerCallback
from transformers.trainer_utils import EvalLoopOutput

from model import MultiTaskWrapper
from utils import caculate_metrics
from transformers import EarlyStoppingCallback

# Module-level logger, will be written to the same log file as main's basicConfig
logger = logging.getLogger(__name__)


class LoggingCallback(TrainerCallback):
    """Write the metrics of Trainer's on_log to the log file, for training process to be logged."""

    def on_log(self, args, state, control, logs=None, **kwargs):
        if logs:
            parts = []
            for k, v in sorted(logs.items()):
                parts.append(f"{k}: {v:.6f}" if isinstance(v, float) else f"{k}: {v}")
            logger.info(" | ".join(parts))


class MultiTaskTrainer(Trainer):  # Wrapper Trainer, add multi-task loss
    """Multi-task trainer"""

    def __init__(self, training_args, args, **kwargs):
        super().__init__(args=training_args, **kwargs)
        # 1. Set training arguments
        self.training_args = training_args

        # 2. Set hyperparameters
        self.num_domains = args.num_domains
        self.num_classes = args.num_classes
        self.lambda_domain = getattr(args, "lambda_domain", 0.2)
        self.lambda_contrast = getattr(args, "lambda_contrast", 0.8)
        self.lambda_cls = getattr(args, "lambda_cls", 1.0)
        self.lambda_lm = getattr(args, "lambda_lm", 0.5)
        # GRL gradient reversal strength upper bound, linearly increase from 0 to grl_lambda during training
        self.grl_lambda = getattr(args, "grl_lambda", 1.0)

    def _ensure_scalar_loss(self, loss, device):
        """Ensure the loss is a scalar"""
        if loss is None:
            return torch.tensor(0.0, device=device)
        return loss.mean() if loss.dim() > 0 else loss

    def compute_loss(self, model, inputs, **kwargs):
        """Calculate multi-task loss.
        default return_metrics is False
        """
        use_domain_loss = kwargs.get("use_domain_loss", False)
        return_metrics = kwargs.get("return_metrics", False)

        # 1. GRL 超参调度（若被 DataParallel 包装需改 model.module）
        real_model = model.module if hasattr(model, "module") else model
        if use_domain_loss and hasattr(real_model, "grl") and getattr(self.state, "max_steps", None):
            progress = min(1.0, self.state.global_step / max(1, self.state.max_steps))
            real_model.grl.lambd = self.grl_lambda * progress

        # 2. forward
        outputs, extra = model(**inputs)
        device = extra["class_loss"].device

        # 2.1 LM loss
        lm_loss = self._ensure_scalar_loss(extra["lm_loss"], device)


        # 2.2 Domain loss (optional)
        if use_domain_loss:
            dom_loss = self._ensure_scalar_loss(extra["domain_loss"], device)
        else:
            dom_loss = torch.tensor(0.0, device=device)

        # 2.3 Contrastive loss
        con_loss = self._ensure_scalar_loss(extra["contrastive_loss"], device)

        # 2.4 Class loss
        cls_loss = self._ensure_scalar_loss(extra["class_loss"], device)

        # 2.5 total loss
        total_loss = (
            self.lambda_cls * cls_loss
            + self.lambda_domain * dom_loss
            + self.lambda_contrast * con_loss
            + self.lambda_lm * lm_loss
        ).float()

        if return_metrics:
            class_logits = extra["class_logits"]  # [B, num_classes]
            batch_predictions = torch.argmax(class_logits, dim=-1).cpu().numpy().tolist()
            batch_labels = inputs["class_id"].cpu().numpy().tolist()
            domain_ids = inputs["domain_id"].cpu().numpy().tolist()
            return total_loss, batch_predictions, batch_labels, domain_ids


        return total_loss

    def evaluation_loop(
        self,
        dataloader,
        description,
        prediction_loss_only=None,
        ignore_keys=None,
        metric_key_prefix="eval",
    ):
        """Rewrite the evaluation loop to ensure the eval_loss is recorded correctly, and collect class_logits for compute_metrics"""
        all_losses = []
        total_samples = 0
        self.model.eval()
        disable_tqdm = not (hasattr(self, "is_local_process_zero") and self.is_local_process_zero())
        all_predictions = []
        all_true_labels = []
        all_domain_ids = []
        with torch.inference_mode():
            for step, inputs in enumerate(tqdm(dataloader, desc=description, disable=disable_tqdm)):
                try:
                    inputs = self._prepare_inputs(inputs)
                    # use compute_loss to calculate eval_loss, and return_metrics=True to collect predictions
                    loss, predictions, labels, domain_ids = self.compute_loss(
                        self.model,
                        inputs,
                        use_domain_loss=False,  # do not calculate domain_loss during evaluation
                        return_metrics=True,
                    )
                    all_losses.append(loss.detach().cpu())
                    batch_size = inputs.get("input_ids", inputs.get("labels", torch.tensor([1]))).shape[0]
                    total_samples += batch_size
                    all_predictions.extend(predictions)
                    all_true_labels.extend(labels)
                    all_domain_ids.extend(domain_ids)
                    del loss, inputs
                    if (step + 1) % 5 == 0 and torch.cuda.is_available():
                        torch.cuda.empty_cache()
                except RuntimeError as e:
                    if "out of memory" in str(e):
                        logger.warning("Evaluation batch %s out of memory, cleaning cache and skipping...", step)
                        if torch.cuda.is_available():
                            for i in range(torch.cuda.device_count()):
                                torch.cuda.empty_cache()
                                torch.cuda.synchronize()
                        continue
                    raise

        metrics = {}
        if all_losses:
            avg_loss = torch.stack(all_losses).mean().item()
            metrics[f"{metric_key_prefix}_loss"] = float(avg_loss)

        overall_accuracy, overall_precision, overall_recall, overall_f1, overall_macro_precision, overall_macro_recall, overall_macro_f1 = caculate_metrics(
            all_true_labels, all_predictions
        )
        # Transform numpy arrays and floats to lists, avoid errors when writing trainer_state.json
        def _to_json_serializable(v: Any) -> Any:
            if isinstance(v, np.ndarray):
                return v.tolist()
            if isinstance(v, (np.floating, np.integer)):
                return float(v) if isinstance(v, np.floating) else int(v)
            return v
        metrics["eval_accuracy"] = _to_json_serializable(overall_accuracy)
        metrics["eval_precision"] = _to_json_serializable(overall_precision)
        metrics["eval_recall"] = _to_json_serializable(overall_recall)
        metrics["eval_f1"] = _to_json_serializable(overall_f1)
        metrics["eval_macro_precision"] = _to_json_serializable(overall_macro_precision)
        metrics["eval_macro_recall"] = _to_json_serializable(overall_macro_recall)
        metrics["eval_macro_f1"] = _to_json_serializable(overall_macro_f1)

        if metrics:
            logger.info("Evaluation metrics (%s): %s", metric_key_prefix, metrics)
            for key, value in sorted(metrics.items()):
                if isinstance(value, float):
                    fmt = f"{value:.6f}" if "loss" in key.lower() else f"{value:.4f} ({value*100:.2f}%)"
                    logger.info("  %s = %s", key, fmt)
                else:
                    logger.info("  %s = %s", key, value)

        return EvalLoopOutput(
            predictions=None,
            label_ids=None,
            metrics=metrics,
            num_samples=total_samples,
        )

    def save_model(self, output_dir: Optional[str] = None, _internal_call: bool = False):
        """Save model（若被 DataParallel 包装则保存内部 module）"""
        super().save_model(output_dir=output_dir, _internal_call=_internal_call)
        model_to_save = self.model.module if hasattr(self.model, "module") else self.model
        torch.save(model_to_save.state_dict(), os.path.join(output_dir, "model.pth"))
        # 2. Save tokenizer
        self.tokenizer.save_pretrained(output_dir)
        # 3. Save training arguments
        torch.save(self.training_args, os.path.join(output_dir, "training_args.pth"))


def _load_state_dict_from_checkpoint(checkpoint_dir, model, logger):
    """from checkpoint directory to load state_dict to model, support pytorch_model.bin, and handle DataParallel's module. prefix"""
    state_dict_path = os.path.join(checkpoint_dir, "pytorch_model.bin")
    if not os.path.isfile(state_dict_path):
        raise FileNotFoundError(f"Checkpoint directory not found pytorch_model.bin: {checkpoint_dir}")
    state_dict = torch.load(state_dict_path, map_location="cpu", weights_only=False)
    missing, unexpected = model.load_state_dict(state_dict, strict=False)
    if missing:
        logger.warning("load_state_dict missing keys: %s", missing[:5] if len(missing) > 5 else missing)
    if unexpected:
        logger.warning("load_state_dict unexpected keys: %s", unexpected[:5] if len(unexpected) > 5 else unexpected)
    logger.info("Loaded model weights from %s", state_dict_path)


def train_model(args, base_model, num_domains, tokenizer, train_dataset, val_dataset, logger):
    """Train model"""
    # 0. Ensure args contains the fields required for multi-task（consistent with argparse in main）
    args.num_domains = num_domains

    # 1. Create model
    model = MultiTaskWrapper(base_model, args)
    resume_path = getattr(args, "resume_from_checkpoint", None)
    if resume_path and os.path.isdir(resume_path):
        _load_state_dict_from_checkpoint(resume_path, model, logger)

    # 2. Create data collator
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

    use_bf16 = torch.cuda.is_available() and torch.cuda.is_bf16_supported()
    overwrite = not (resume_path and os.path.isdir(resume_path))

    # 3. Set training arguments
    training_args = TrainingArguments(
        output_dir=args.output_dir,
        overwrite_output_dir=overwrite,
        num_train_epochs=args.num_train_epochs,
        per_device_train_batch_size=args.per_device_train_batch_size,
        per_device_eval_batch_size=args.per_device_eval_batch_size,
        gradient_accumulation_steps=args.gradient_accumulation_steps,
        learning_rate=args.learning_rate,
        bf16=use_bf16,
        fp16=not use_bf16,
        logging_steps=args.logging_steps,
        save_steps=args.save_steps,
        eval_steps=args.eval_steps,
        eval_strategy="steps",
        save_strategy=args.save_strategy,
        load_best_model_at_end=args.load_best_model_at_end,
        metric_for_best_model=args.metric_for_best_model,
        greater_is_better=args.metric_for_best_model != "eval_loss",  
        save_total_limit=1,
        report_to="none",
        remove_unused_columns=False,
        warmup_ratio=0.05,
        save_safetensors=False,
    )

    # 4. Create Trainer (add LoggingCallback to write step loss to log file)
    trainer = MultiTaskTrainer(
        model=model,
        training_args=training_args,
        args=args,
        train_dataset=train_dataset,
        eval_dataset=val_dataset,
        data_collator=multitask_collator,
        tokenizer=tokenizer,
        callbacks=[LoggingCallback()],
    #     callbacks=[
    #     LoggingCallback(),
    #     EarlyStoppingCallback(
    #         early_stopping_patience=3,      # Stop if no improvement for 3 consecutive eval steps (by "eval steps")
    #         early_stopping_threshold=0.0,   # At least how much improvement is considered "improvement"
    #     ),
    # ],
    )

    logger.info("Training model...")
    # If trainer_state.json exists, resume the training from the last checkpoint, otherwise only resume the weights and start from step 0
    if resume_path and os.path.isdir(resume_path):
        has_trainer_state = os.path.isfile(os.path.join(resume_path, "trainer_state.json"))
        trainer.train(resume_from_checkpoint=resume_path if has_trainer_state else None)
    else:
        trainer.train()
    logger.info("Training completed!")

    # 5. Save the best model
    best_model_path = os.path.join(args.output_dir, "best_model")
    trainer.save_model(best_model_path)
    logger.info(f"Best model saved to: {best_model_path}")

