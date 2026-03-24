from utils import _is_distributed, _local_rank, is_main_process, load_jsonl
from datasets import Dataset
from transformers import AutoTokenizer, AutoModelForCausalLM
from peft import LoraConfig, get_peft_model, TaskType
import torch
import random
import logging
LORA_R = 16
LORA_ALPHA = 32
LORA_DROPOUT = 0.1
LORA_TARGET_MODULES = [
    "q_proj", "k_proj", "v_proj", "o_proj",
    "gate_proj", "up_proj", "down_proj"
]
VALIDATION_SPLIT = 0.2

logger = logging.getLogger(__name__)

def preprocess_function(examples, tokenizer, max_length: int, is_test=False):
    batch_size = len(examples["instruction"])

    all_input_ids = []
    all_attention_mask = []
    all_labels = []

    for i in range(batch_size):
        instruction = examples["instruction"][i]
        input_text = examples["input_text"][i].rstrip() + "\n\nAnswer:"
        output_text = examples["output_text"][i]

        messages = [
            {"role": "system", "content": instruction},
            {"role": "user", "content": input_text},
        ]

        prompt_text = tokenizer.apply_chat_template(
            messages,
            tokenize=False,
            add_generation_prompt=True,
        )
        prompt_ids = tokenizer(prompt_text, add_special_tokens=False)["input_ids"]

        if not is_test:
            answer_text = " " + output_text.strip() + tokenizer.eos_token
            answer_ids = tokenizer(answer_text, add_special_tokens=False)["input_ids"]

            max_prompt_len = max_length - len(answer_ids)
            if max_prompt_len <= 0:
                answer_ids = answer_ids[:max_length]
                prompt_ids = []
            else:
                prompt_ids = prompt_ids[:max_prompt_len]

            input_ids = prompt_ids + answer_ids
            labels = [-100] * len(prompt_ids) + answer_ids
            attention_mask = [1] * len(input_ids)
        else:
            prompt_ids = prompt_ids[:max_length]
            input_ids = prompt_ids
            attention_mask = [1] * len(input_ids)
            labels = [-100] * len(input_ids)

        all_input_ids.append(input_ids)
        all_attention_mask.append(attention_mask)
        all_labels.append(labels)

    return {
        "input_ids": all_input_ids,
        "attention_mask": all_attention_mask,
        "labels": all_labels,
    }


def prepare_datasets(train_seed: int, split_seed: int, train_data_path: str, test_data_path: str):
    """
    Keep val/test split fixed across all runs by default.
    If you really want a different val/test split for every seed, set split_seed=train_seed.
    """
    logger.info("Loading datasets...")
    train_samples = load_jsonl(train_data_path)
    test_samples = load_jsonl(test_data_path)
    # train_samples = train_samples[:1000]
    # test_samples = test_samples[:1000]
    logger.info(f"Train samples: {len(train_samples)}")
    logger.info(f"Test samples: {len(test_samples)}")

    split_rng = random.Random(split_seed)
    split_rng.shuffle(test_samples)

    val_size = int(len(test_samples) * VALIDATION_SPLIT)
    val_samples = test_samples[:val_size]
    test_samples_remaining = test_samples[val_size:]

    logger.info(f"Validation samples: {len(val_samples)}")
    logger.info(f"Test samples (remaining): {len(test_samples_remaining)}")

    train_dataset = Dataset.from_list(train_samples).shuffle(seed=train_seed)
    val_dataset = Dataset.from_list(val_samples)
    test_dataset = Dataset.from_list(test_samples_remaining)

    return train_dataset, val_dataset, test_dataset, test_samples_remaining


def setup_model_and_tokenizer(base_model_path: str):
    logger.info(f"Loading model and tokenizer: {base_model_path}")

    tokenizer = AutoTokenizer.from_pretrained(base_model_path, trust_remote_code=True)
    if tokenizer.pad_token is None:
        tokenizer.pad_token = tokenizer.eos_token
        tokenizer.pad_token_id = tokenizer.eos_token_id
    # Decoder-only model inference/training should left padding, ensure the prompt position is correct when generating.
    tokenizer.padding_side = "left"

    if _is_distributed():
        device_map = {"": _local_rank()}
    else:
        device_map = "auto" if torch.cuda.is_available() else None

    model = AutoModelForCausalLM.from_pretrained(
        base_model_path,
        torch_dtype=torch.float16 if torch.cuda.is_available() else torch.float32,
        device_map=device_map,
        trust_remote_code=True,
    )

    lora_config = LoraConfig(
        task_type=TaskType.CAUSAL_LM,
        r=LORA_R,
        lora_alpha=LORA_ALPHA,
        lora_dropout=LORA_DROPOUT,
        target_modules=LORA_TARGET_MODULES,
        bias="none",
    )
    model = get_peft_model(model, lora_config)

    if is_main_process():
        model.print_trainable_parameters()

    return model, tokenizer