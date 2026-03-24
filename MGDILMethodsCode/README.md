# TrainDomain: Multi-task domain adaptation with Qwen + LoRA

This directory trains and evaluates an instruction-tuned **Qwen** causal LM with **LoRA** and **multi-task heads**: classification, domain adversarial learning, and supervised contrastive learning.

## 1. How to run

### 1.1 Environment and dependencies

- Python 3; **CUDA** and matching **PyTorch** are recommended.
- Main packages (examples): `transformers`, `peft`, `datasets`, `torch`, `numpy`, `scikit-learn`, `tqdm`.

Install according to your environment. If you load Qwen weights from Hugging Face, ensure the model path is reachable (local folder or cache).

### 1.2 Data format (JSONL)

One JSON object per line. For training, each record should include:

| Field | Description |
|------|-------------|
| `instruction` | System / task description |
| `input_text` | User-side input |
| `label` | Class ID for classification (integer) |
| `domain_id` | Domain ID (integer; used for domain classification and contrastive learning) |

The **validation set** is carved out of the file at `test_data_path` using **`validation_split`** (shuffled, first portion). The remainder is the **test set**.

### 1.3 Paths you must set

Before running, point these arguments to your machine:

- `--train_data_path`: training JSONL  
- `--test_data_path`: JSONL used to build validation + test splits  
- `--model_path`: base model directory (e.g. Qwen2.5-Instruct)  
- `--output_dir`: output directory for checkpoints and `test_results.json`  
- `--logging_path`: log file path  

Optional: `CUDA_VISIBLE_DEVICES` is set to `"0"` at the top of `main_lora.py`; change it for multi-GPU setups.

### 1.4 Training

Then run from this directory:

```bash
cd /path/to/TrainDomain
python main_lora.py \
  --train_data_path /path/to/train.jsonl \
  --test_data_path /path/to/test.jsonl \
  --model_path /path/to/Qwen2.5-1.5B-Instruct \
  --output_dir /path/to/output \
  --logging_path /path/to/train.log
```

Common tunables include `--num_train_epochs`, `--learning_rate`, `--per_device_train_batch_size`, `--save_steps`, `--eval_steps`, `--lora_r`, `--lora_alpha`, `--lambda_domain`, `--lambda_contrast`, `--lambda_cls`, `--seed`, etc. (see `argparse` in `main_lora.py`).

## 2. Code files overview

| File | Role |
|------|------|
| **`main_lora.py`** | **Entry point**: parses CLI args; sets seeds and logging; calls `utils.prepare_datasets` and preprocessing; `utils.setup_model_and_tokenizer` loads the base model and LoRA; runs **`train_model`** or **`test_model`**; with multiple seeds, aggregates metrics to `seed_summary.json`. |
| **`utils.py`** | **Data and model helpers**: `load_jsonl`; `prepare_datasets` splits train/val/test and infers `num_domains`; `setup_model_and_tokenizer` loads tokenizer, Qwen, enables gradient checkpointing, applies LoRA; `preprocess_function` builds chat templates from `instruction` / `input_text` and `labels` (prompt masked, LM loss on answers only) plus `domain_id` and `class_id`; `caculate_metrics` computes accuracy and macro metrics. |
| **`model.py`** | **Architecture and losses**: `ProjectionHead` (contrastive projection); `DomainDiscriminator` and **GRL** (gradient reversal for domain adversarial training); `ClassClassifier`; `SupConLoss` (supervised contrastive loss with same-class cross-domain positives); **`MultiTaskWrapper`** wraps the base LM and returns LM, domain, classification, and contrastive terms plus `class_logits` for the Trainer. |
| **`train.py`** | **Training**: `MultiTaskTrainer` subclasses Hugging Face `Trainer`, combines classification, domain, contrastive, and LM losses in `compute_loss`, and schedules GRL `lambda` during training; custom `evaluation_loop` for correct validation metrics; `train_model` builds `MultiTaskWrapper`, multitask collator, `TrainingArguments`, and Trainer, then saves `best_model`. |
| **`test.py`** | **Evaluation**: loads tokenizer, `pytorch_model.bin`, and `MultiTaskWrapper` from a checkpoint directory; runs batched forward passes; reports overall and **per-domain** metrics and confusion matrices; writes `test_results.json`. |

