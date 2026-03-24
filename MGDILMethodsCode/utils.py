import random
from datasets import Dataset
import json
import torch
from transformers import AutoTokenizer, AutoModelForCausalLM
from peft import LoraConfig, TaskType, get_peft_model
from sklearn.metrics import accuracy_score, precision_recall_fscore_support, confusion_matrix
import numpy as np
        
def load_jsonl(file_path):
    """Load data from JSONL file"""
    samples = []
    try:
        with open(file_path, 'r', encoding='utf-8') as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    item = json.loads(line)
                    samples.append(item)
                except json.JSONDecodeError as e:
                    print(f"Warning: skipping invalid JSON line: {e}")
                    continue
        return samples
    except FileNotFoundError:
        print(f"Error: file {file_path} not found")
        return []
    except Exception as e:
        print(f"Error: loading file {file_path} failed: {e}")
        return []

def prepare_datasets(args, logger):
    """Prepare datasets for training"""
    logger.info("Loading datasets...")  
    # 1. Load training dataset
    train_samples = load_jsonl(args.train_data_path)
    logger.info(f"Training dataset size: {len(train_samples)}")
    # 2. Load test dataset
    test_samples = load_jsonl(args.test_data_path)
    logger.info(f"Test dataset size: {len(test_samples)}")

    # 3. Split test dataset into validation set (20%)ß
    random.seed(args.seed)
    random.shuffle(test_samples)
    val_size = int(len(test_samples) * args.validation_split)
    val_samples = test_samples[:val_size]
    test_samples_remaining = test_samples[val_size:]
    
    logger.info(f"Validation dataset size: {len(val_samples)}")
    logger.info(f"Test dataset size: {len(test_samples_remaining)}")
    
    # 4. Determine number of domains
    all_domains = set()
    for sample in train_samples + test_samples:
        domain_id = sample.get("domain_id", 0)
        all_domains.add(int(domain_id))
    num_domains = max(all_domains) + 1 if all_domains else 1
    logger.info(f"Detected {num_domains} domains")
    
    # 5. Convert to Dataset format
    train_dataset = Dataset.from_list(train_samples).shuffle(seed=args.seed)
    val_dataset = Dataset.from_list(val_samples)
    test_dataset = Dataset.from_list(test_samples_remaining)
    
    return train_dataset, val_dataset, test_dataset, num_domains

def setup_model_and_tokenizer(args, logger):
    """Setup model and tokenizer"""
    logger.info(f"Loading model and tokenizer: {args.model_path}")
    # 1. Load tokenizer
    tokenizer = AutoTokenizer.from_pretrained(args.model_path, trust_remote_code=True)
    if tokenizer.pad_token is None:
        tokenizer.pad_token = tokenizer.eos_token
        tokenizer.pad_token_id = tokenizer.eos_token_id
    logger.info(f"Tokenizer configuration")
    
    # 2. Set device map cuda:0
    device_map = {"": 0} if torch.cuda.is_available() else None
    logger.info(f"Device map: {device_map}")

    # 3. Load base model
    base_model = AutoModelForCausalLM.from_pretrained(
        args.model_path,
        torch_dtype=torch.bfloat16 if torch.cuda.is_available() else torch.float32,
        trust_remote_code=True,
        attn_implementation="sdpa",
        device_map=device_map,
    )
    base_model.config.use_cache = False
    base_model.config.output_hidden_states = True
    base_model.gradient_checkpointing_enable()
    logger.info(f"Base model configuration: {base_model.config}")

    # 4. Configure LoRA
    lora_config = LoraConfig(
        task_type=TaskType.CAUSAL_LM,
        r=args.lora_r,
        lora_alpha=args.lora_alpha,
        lora_dropout=args.lora_dropout,
        target_modules=args.lora_target_modules,
        bias="none",
    )
    logger.info(f"LoRA configuration: {lora_config}")
    # 5. Apply LoRA
    base_model = get_peft_model(base_model, lora_config)
    base_model.print_trainable_parameters()
    logger.info(f"LoRA model trainable parameters: {base_model.print_trainable_parameters()}")

    # 6. Return model and tokenizer
    return base_model, tokenizer

def preprocess_function(examples, tokenizer, max_length, logger, is_test=False):
    """Preprocess function"""
    logger.info("Preprocessing data...")
    # 1. Get dataset size
    dataset_size = len(examples["instruction"])
    # 2. Preprocess data
    all_input_ids = []
    all_attention_mask = []
    all_labels = []
    all_domain_ids = []
    all_class_ids = []
    for i in range(dataset_size):
        instruction = examples["instruction"][i]
        if is_test:
            input_text = examples["input_text"][i].rstrip()
        else:
            input_text = examples["input_text"][i].rstrip() + "\n\nAnswer:"        
            output_text = examples["output_text"][i]

        # 3. Build messages
        messages = [
            {"role": "system", "content": instruction},
            {"role": "user", "content": input_text},
        ]
        
        # 4. Generate prompt text
        prompt_text = tokenizer.apply_chat_template(
            messages,
            tokenize=False,
            add_generation_prompt=True,
        )
        prompt_enc = tokenizer(prompt_text, add_special_tokens=False)
        prompt_ids = prompt_enc["input_ids"]

        # 5. Generate answer text
        if not is_test:
            answer = output_text.strip()
            answer_text = " " + answer + tokenizer.eos_token
            answer_enc = tokenizer(answer_text, add_special_tokens=False)
            answer_ids = answer_enc["input_ids"]
            input_ids = prompt_ids + answer_ids
            if len(input_ids) > max_length:
                max_answer_len = max_length - len(prompt_ids)
                if max_answer_len > 0:
                    answer_ids = answer_ids[:max_answer_len]
                    input_ids = prompt_ids + answer_ids
                else:
                    input_ids = prompt_ids[:max_length]
                    answer_ids = []
            labels = [-100] * len(prompt_ids) + answer_ids
        else:
            input_ids = prompt_ids
            labels = [-100] * len(prompt_ids)

            
        attention_mask = [1] * len(input_ids)
        if len(labels) != len(input_ids):
            labels = labels[:len(input_ids)]
        
        all_input_ids.append(input_ids)
        all_attention_mask.append(attention_mask)
        all_labels.append(labels)
        
        # 8. Get domain and class_id
        domain_id = int(examples.get("domain_id", [0] * dataset_size)[i])
        class_id = int(examples.get("label", [0] * dataset_size)[i])
        all_domain_ids.append(domain_id)
        all_class_ids.append(class_id)
    
    return {
        "input_ids": all_input_ids,
        "attention_mask": all_attention_mask,
        "labels": all_labels,
        "domain_id": all_domain_ids,
        "class_id": all_class_ids,
    }


def caculate_metrics(true_labels, predictions):
    """Caculate metrics"""
    accuracy = accuracy_score(true_labels, predictions)
    precision, recall, f1, _ = precision_recall_fscore_support(
        true_labels, predictions, average=None, zero_division=0
    )
    macro_precision = np.mean(precision)
    macro_recall = np.mean(recall)
    macro_f1 = np.mean(f1)
    return accuracy, precision, recall, f1, macro_precision, macro_recall, macro_f1