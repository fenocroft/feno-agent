+++
title = "Local models and prompt caching"
description = "Connect vLLM, llama.cpp, or Ollama and tune concurrency and context."
weight = 40
[taxonomies]
topics = ["inference"]
+++

FenoCroft uses an external endpoint. Start your inference server separately and choose a model that supports tool calls for worker runs. Use an OpenAI-compatible `/v1` base URL for vLLM, `llama-server`, or Ollama. Confirm that the model name matches the endpoint's exposed identifier.

Edit the generated provider and model profile rather than replacing the rest of your config:

```toml
[providers.local_vllm]
protocol = "openai_chat"
base_url = "http://127.0.0.1:8000/v1"
api_key_env = ""
max_concurrency = 2

[models.local_primary]
provider = "local_vllm"
model = "your-served-model"
max_context_tokens = 32768
max_output_tokens = 4096
temperature = 0.0
compaction_trigger_ratio = 0.70
```

Use the server's actual port: Ollama commonly listens on `11434`, and `llama-server` commonly uses `8080`. FenoCroft also supports `openai_responses` and `anthropic_messages` for corresponding APIs. Store keys in the environment referenced by `api_key_env`; they stay in the daemon.

## Get more out of the KV cache

* Enable prefix reuse in the inference server if it supports it (for example, vLLM's prefix caching). FenoCroft sorts tools and repository context and freezes each run's skill catalog and core memory to make the worker prefix reusable.
* Start with a conservative `max_concurrency`. An idle model may fit in memory while simultaneous long contexts do not. On unified-memory hardware, account for other processes using the same memory pool.
* Set `max_context_tokens` to the actual context configured on the server. FenoCroft compacts older paired turns when the configured ratio is reached.
* Use the same resident model for gate and worker profiles if avoiding weight reloads matters more than latency. You can also choose separate gate, worker, compactor, and escalation profiles.
