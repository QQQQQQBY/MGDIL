from utils import set_seed, get_seed_dir, get_trainer_dir, get_best_model_dir, is_main_process, _is_distributed, get_test_samples_path, get_test_info_path
from preprocess import preprocess_function, prepare_datasets, setup_model_and_tokenizer
import torch
import logging
import os
from transformers import DataCollatorForSeq2Seq, TrainingArguments, Trainer, EarlyStoppingCallback
import json
import gc
logger = logging.getLogger(__name__)
# -----------------------------------------------------------------------------
# Train
# -----------------------------------------------------------------------------
def train(seed: int, output_dir: str, base_model_path: str, train_data_path: str, test_data_path: str, epochs: int, batch_size: int, gradient_accumulation_steps: int, learning_rate: float, max_length: int):
    """
    Train the model for the given seed.
    """
    # 1. Set seed
    set_seed(seed)

    # 2. Get directories
    seed_dir = get_seed_dir(seed, output_dir)
    trainer_output_dir = get_trainer_dir(seed, output_dir)
    best_model_path = get_best_model_dir(seed, output_dir)

    os.makedirs(seed_dir, exist_ok=True)
    os.makedirs(trainer_output_dir, exist_ok=True)

    logger.info("=" * 80)
    logger.info(f"Start training for seed {seed}")
    logger.info(f"Seed output dir: {seed_dir}")
    logger.info("=" * 80)

    # 3. Prepare datasets
    train_dataset, val_dataset, test_dataset, test_samples_list = prepare_datasets(seed, seed, train_data_path, test_data_path)

    # 4. Setup model and tokenizer
    model, tokenizer = setup_model_and_tokenizer(base_model_path)

    # 5. Preprocess datasets
    logger.info("Preprocessing datasets...")
    train_dataset = train_dataset.map(
        lambda x: preprocess_function(x, tokenizer, max_length, is_test=False),
        batched=True,
        remove_columns=train_dataset.column_names,
    )
    val_dataset = val_dataset.map(
        lambda x: preprocess_function(x, tokenizer, max_length, is_test=False),
        batched=True,
        remove_columns=val_dataset.column_names,
    )

    # 6. Setup data collator
    data_collator = DataCollatorForSeq2Seq(
        tokenizer=tokenizer,
        model=model,
        label_pad_token_id=-100,
        pad_to_multiple_of=8 if torch.cuda.is_available() else None,
    )

    # 7. Setup training arguments
    training_args = TrainingArguments(
        output_dir=trainer_output_dir, # Directory where checkpoints and other trainer outputs are written.
        overwrite_output_dir=True, # Overwrite the output directory if it exists.
        num_train_epochs=epochs,
        per_device_train_batch_size=batch_size, # Batch size per device for training.
        per_device_eval_batch_size=batch_size, # Batch size per device for evaluation.
        gradient_accumulation_steps=gradient_accumulation_steps,
        learning_rate=learning_rate, # Learning rate for the optimizer.
        warmup_ratio=0.05,
        fp16=torch.cuda.is_available(), # Whether to use half-precision.
        seed=seed, # Seed for reproducibility.
        data_seed=seed, # Seed for data reproducibility.
        # 8. Setup logging
        logging_strategy="steps", 
        logging_steps=10,
        # 9. Setup evaluation strategy
        eval_strategy="steps",
        eval_steps=100,
        # 10. Setup save strategy
        save_strategy="steps",
        save_steps=100,
        # 11. Setup load best model at end
        load_best_model_at_end=True,
        metric_for_best_model="eval_loss",
        greater_is_better=False,
        save_total_limit=2,
        # 12. Setup report to
        report_to="none",
        # 13. Setup remove unused columns
        remove_unused_columns=False, # Whether to remove unused columns.
        disable_tqdm=False, # Whether to disable the tqdm progress bar.
        run_name=f"seed_{seed}",
        log_level="info",
        log_level_replica="error",
        log_on_each_node=False,
    )

    # 8. Setup trainer
    trainer = Trainer(
        model=model,
        args=training_args,
        train_dataset=train_dataset,
        eval_dataset=val_dataset,
        data_collator=data_collator,
        callbacks=[EarlyStoppingCallback(early_stopping_patience=10)],
    )

    # 9. Start training
    logger.info("Starting training...")
    trainer.train()

    # 10. Save best model
    if is_main_process():
        logger.info(f"Best checkpoint for seed {seed}: {trainer.state.best_model_checkpoint}")
        logger.info(f"Saving best adapter/tokenizer to: {best_model_path}")
        trainer.save_model(best_model_path)
        tokenizer.save_pretrained(best_model_path)

        # 11. Save test samples
        with open(get_test_samples_path(seed, output_dir), "w", encoding="utf-8") as f:
            json.dump(test_samples_list, f, indent=2, ensure_ascii=False)

        # 12. Save test info
        test_info = {
            "seed": seed,
            "test_samples": len(test_samples_list),
            "test_data_path": test_data_path,
            "test_samples_file": get_test_samples_path(seed, output_dir),
            "best_model_dir": best_model_path,
        }
        with open(get_test_info_path(seed, output_dir), "w", encoding="utf-8") as f:
            json.dump(test_info, f, indent=2, ensure_ascii=False)
    # 13. Wait for all processes to finish training
    if _is_distributed() and torch.distributed.is_initialized():
        torch.distributed.barrier()
    # 14. Clean up
    del trainer, model, tokenizer, train_dataset, val_dataset, test_dataset
    gc.collect()
    if torch.cuda.is_available():
        torch.cuda.empty_cache()
