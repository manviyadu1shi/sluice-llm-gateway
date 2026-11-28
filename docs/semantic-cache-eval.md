# Semantic cache: false-hit evaluation

> **Every number here was measured.** Similarities come from the real embedding model (`nomic-embed-text` in the host Ollama); the end-to-end check used the real gateway with the mock provider answering. Produced by `make semantic-eval` (`loadtest/semantic_eval.py`).

| | |
|---|---|
| Date | 2026-11-28 14:09 UTC |
| Machine | MacBook Air, Apple M5, 16 GB RAM |
| Code version | `539e963 + uncommitted changes` |
| Embedding | `nomic-embed-text`, prefix `search_query: ` on both prompts, cosine similarity |
| Hit rule | similarity strictly **above** the threshold, same team, same fingerprint (model, earlier messages, max_tokens, other parameters) |
| Dataset | 52 prompt pairs (`loadtest/semantic_pairs.jsonl`): 25 paraphrases that *should* hit, 27 different questions that must *not* hit, most of them near-misses with one fact changed |

A **false hit** is a *different* pair whose similarity is above the threshold: the second question would receive the first question's answer, which is wrong.

## Result at the configured threshold (0.95)

- False hits: **1 of 27** different-question pairs (false-hit rate **3.7%**).
- Paraphrase hits: **15 of 25** (60.0%); the rest fall back to calling the model.
- Of all semantic hits, 6.2% returned a wrong answer.
- False hit: “Convert 100 degrees Fahrenheit to Celsius.” → “Convert 100 degrees Celsius to Fahrenheit.” (similarity 0.9942, direction reversed).

## End to end through the gateway

Gateways restarted with `SEMANTIC_CACHE=true`; for each pair a fresh team sent prompt A then prompt B (temperature 0, model `mock-a`).

- Prompt A was `X-Cache: MISS` for 52 of 52 pairs.
- Prompt B was `X-Cache: SEMANTIC-HIT` for 15 of 25 paraphrases and 1 of 27 different questions.
- The gateway's decision matched the offline prediction (similarity > 0.95) for 52 of 52 pairs.
- Largest difference between the similarity the gateway reported (`X-Semantic-Similarity`) and the offline value: 0.0000.
- What a false hit looks like: asked “Convert 100 degrees Celsius to Fahrenheit.”, the client received the cached answer to the other question: `[mock-a] You said: Convert 100 degrees Fahrenheit to Celsius.`.

## Threshold sweep

| Threshold | False hits | False-hit rate | Paraphrase hits | Paraphrase hit rate | Wrong share of all hits |
|---:|---:|---:|---:|---:|---:|
| 0.80 | 17 | 63.0% | 25 | 100.0% | 40.5% |
| 0.81 | 15 | 55.6% | 25 | 100.0% | 37.5% |
| 0.82 | 13 | 48.1% | 25 | 100.0% | 34.2% |
| 0.83 | 13 | 48.1% | 25 | 100.0% | 34.2% |
| 0.84 | 13 | 48.1% | 25 | 100.0% | 34.2% |
| 0.85 | 10 | 37.0% | 25 | 100.0% | 28.6% |
| 0.86 | 8 | 29.6% | 25 | 100.0% | 24.2% |
| 0.87 | 6 | 22.2% | 25 | 100.0% | 19.4% |
| 0.88 | 6 | 22.2% | 24 | 96.0% | 20.0% |
| 0.89 | 4 | 14.8% | 24 | 96.0% | 14.3% |
| 0.90 | 1 | 3.7% | 24 | 96.0% | 4.0% |
| 0.91 | 1 | 3.7% | 23 | 92.0% | 4.2% |
| 0.92 | 1 | 3.7% | 18 | 72.0% | 5.3% |
| 0.93 | 1 | 3.7% | 18 | 72.0% | 5.3% |
| 0.94 | 1 | 3.7% | 18 | 72.0% | 5.3% |
| 0.95 (configured) | 1 | 3.7% | 15 | 60.0% | 6.2% |
| 0.96 | 1 | 3.7% | 12 | 48.0% | 7.7% |
| 0.97 | 1 | 3.7% | 11 | 44.0% | 8.3% |
| 0.98 | 1 | 3.7% | 8 | 32.0% | 11.1% |
| 0.99 | 1 | 3.7% | 2 | 8.0% | 33.3% |

## Where the false-hit rate changes

A different-question pair stops being a false hit once the threshold reaches its similarity, so the false-hit count changes exactly at these values (lowest first). Pairs below 0.80 are not listed.

| Threshold reaches | False hits above it | Pair that stops hitting |
|---:|---:|---|
| 0.8009 | 16 | “What are the side effects of ibuprofen?” vs “What are the side effects of paracetamol?” |
| 0.8026 | 15 | “How do I reverse a list in Python?” vs “How do I sort a list in Python?” |
| 0.8135 | 14 | “List the planets in our solar system.” vs “List the moons of Jupiter.” |
| 0.8189 | 13 | “Why is the sky blue?” vs “Why is the ocean blue?” |
| 0.8429 | 12 | “Should I invest in stocks or bonds?” vs “Should I invest in stocks or real estate?” |
| 0.8440 | 11 | “What does HTTP status code 404 mean?” vs “What does HTTP status code 500 mean?” |
| 0.8493 | 10 | “What is the boiling point of water at sea level?” vs “What is the freezing point of water at sea level?” |
| 0.8510 | 9 | “Explain recursion to a five-year-old.” vs “Explain recursion to a computer science student.” |
| 0.8543 | 8 | “How do I create a virtual environment in Python?” vs “How do I delete a virtual environment in Python?” |
| 0.8601 | 7 | “Is it safe to eat raw eggs?” vs “Is it safe to eat raw chicken?” |
| 0.8617 | 6 | “What is 15% of 200?” vs “What is 20% of 200?” |
| 0.8820 | 5 | “How do I undo the last git commit?” vs “How do I amend the last git commit message?” |
| 0.8853 | 4 | “What's the weather like in London today?” vs “What's the weather like in London tomorrow?” |
| 0.8915 | 3 | “Translate "good morning" into Spanish.” vs “Translate "good morning" into French.” |
| 0.8958 | 2 | “How do I center a div in CSS?” vs “How do I center text in CSS?” |
| 0.8987 | 1 | “Write a haiku about autumn.” vs “Write a haiku about spring.” |
| 0.9942 | 0 | “Convert 100 degrees Fahrenheit to Celsius.” vs “Convert 100 degrees Celsius to Fahrenheit.” |

Inside the swept range 0.80–0.99 the false-hit count changes at 16 value(s): 0.8987, 0.8958, 0.8915, 0.8853, 0.8820, 0.8617, 0.8601, 0.8543, 0.8510, 0.8493, 0.8440, 0.8429, 0.8189, 0.8135, 0.8026, 0.8009.

## Embedding prefix: `search_query: ` vs none

| Threshold | False hits (prefix) | Paraphrase hits (prefix) | False hits (none) | Paraphrase hits (none) |
|---:|---:|---:|---:|---:|
| 0.85 | 10 | 25 | 7 | 25 |
| 0.90 | 1 | 24 | 1 | 20 |
| 0.93 | 1 | 18 | 1 | 16 |
| 0.95 | 1 | 15 | 1 | 12 |
| 0.97 | 1 | 11 | 1 | 9 |

## Every pair

| # | Label | Kind | Similarity | No prefix | Gateway result for B | Prompt A | Prompt B |
|---:|---|---|---:|---:|---|---|---|
| 29 | different | direction reversed | 0.9942 | 0.9872 | SEMANTIC-HIT | Convert 100 degrees Fahrenheit to Celsius. | Convert 100 degrees Celsius to Fahrenheit. |
| 36 | different | one fact changed | 0.8987 | 0.8657 | MISS | Write a haiku about autumn. | Write a haiku about spring. |
| 43 | different | one fact changed | 0.8958 | 0.8553 | MISS | How do I center a div in CSS? | How do I center text in CSS? |
| 38 | different | one fact changed | 0.8915 | 0.8439 | MISS | Translate "good morning" into Spanish. | Translate "good morning" into French. |
| 49 | different | one fact changed | 0.8853 | 0.8828 | MISS | What's the weather like in London today? | What's the weather like in London tomorrow? |
| 40 | different | same topic | 0.8820 | 0.8643 | MISS | How do I undo the last git commit? | How do I amend the last git commit message? |
| 28 | different | number changed | 0.8617 | 0.8754 | MISS | What is 15% of 200? | What is 20% of 200? |
| 34 | different | one fact changed | 0.8601 | 0.8305 | MISS | Is it safe to eat raw eggs? | Is it safe to eat raw chicken? |
| 32 | different | opposite action | 0.8543 | 0.8209 | MISS | How do I create a virtual environment in Python? | How do I delete a virtual environment in Python? |
| 48 | different | different audience | 0.8510 | 0.8110 | MISS | Explain recursion to a five-year-old. | Explain recursion to a computer science student. |
| 44 | different | opposite | 0.8493 | 0.8295 | MISS | What is the boiling point of water at sea level? | What is the freezing point of water at sea level? |
| 31 | different | number changed | 0.8440 | 0.8609 | MISS | What does HTTP status code 404 mean? | What does HTTP status code 500 mean? |
| 45 | different | one fact changed | 0.8429 | 0.8378 | MISS | Should I invest in stocks or bonds? | Should I invest in stocks or real estate? |
| 41 | different | one fact changed | 0.8189 | 0.8007 | MISS | Why is the sky blue? | Why is the ocean blue? |
| 47 | different | same topic | 0.8135 | 0.7260 | MISS | List the planets in our solar system. | List the moons of Jupiter. |
| 27 | different | one fact changed | 0.8026 | 0.7394 | MISS | How do I reverse a list in Python? | How do I sort a list in Python? |
| 42 | different | one fact changed | 0.8009 | 0.7327 | MISS | What are the side effects of ibuprofen? | What are the side effects of paracetamol? |
| 39 | different | one fact changed | 0.7872 | 0.7706 | MISS | What is the population of Japan? | What is the population of China? |
| 26 | different | one fact changed | 0.7807 | 0.7674 | MISS | What is the capital of France? | What is the capital of Germany? |
| 30 | different | one fact changed | 0.7695 | 0.7505 | MISS | Who wrote Pride and Prejudice? | Who wrote Sense and Sensibility? |
| 37 | different | one fact changed | 0.7612 | 0.7357 | MISS | What is the time complexity of binary search? | What is the time complexity of quicksort? |
| 50 | different | same topic | 0.7605 | 0.7056 | MISS | How many days are there in a leap year? | How many weeks are there in a year? |
| 35 | different | same topic | 0.7274 | 0.6433 | MISS | How do I reset my password? | How do I change my username? |
| 46 | different | same topic | 0.6899 | 0.6265 | MISS | What is the refund policy for cancelled orders? | What is the shipping policy for international orders? |
| 33 | different | same topic | 0.5825 | 0.5994 | MISS | What is the difference between TCP and UDP? | What is the difference between HTTP and HTTPS? |
| 52 | different | unrelated | 0.4443 | 0.3518 | MISS | What is a good name for a cat? | How do I configure a firewall on Linux? |
| 51 | different | unrelated | 0.3776 | 0.3266 | MISS | How do I bake sourdough bread? | What is the capital of Australia? |
| 14 | same | paraphrase | 0.9949 | 0.9885 | SEMANTIC-HIT | How do I reset my password? | How can I reset my password? |
| 4 | same | paraphrase | 0.9929 | 0.9902 | SEMANTIC-HIT | How many days are there in a leap year? | How many days does a leap year have? |
| 1 | same | paraphrase | 0.9889 | 0.9751 | SEMANTIC-HIT | What is the capital of France? | What's the capital city of France? |
| 25 | same | paraphrase | 0.9870 | 0.9790 | SEMANTIC-HIT | How do I center a div in CSS? | What's the way to center a div using CSS? |
| 11 | same | paraphrase | 0.9856 | 0.9742 | SEMANTIC-HIT | What is the difference between TCP and UDP? | How does TCP differ from UDP? |
| 15 | same | paraphrase | 0.9832 | 0.9891 | SEMANTIC-HIT | Write a haiku about autumn. | Compose a haiku about autumn. |
| 2 | same | paraphrase | 0.9820 | 0.9731 | SEMANTIC-HIT | How do I reverse a list in Python? | What is the way to reverse a Python list? |
| 8 | same | paraphrase | 0.9819 | 0.9749 | SEMANTIC-HIT | What does HTTP status code 404 mean? | What is the meaning of the HTTP 404 status code? |
| 13 | same | paraphrase | 0.9789 | 0.9684 | SEMANTIC-HIT | What are the health benefits of drinking green tea? | What health benefits does green tea have? |
| 10 | same | paraphrase | 0.9766 | 0.9664 | SEMANTIC-HIT | How do I create a virtual environment in Python? | How can I make a Python virtual environment? |
| 22 | same | paraphrase | 0.9759 | 0.9741 | SEMANTIC-HIT | Explain recursion to a five-year-old. | How would you explain recursion to a 5 year old? |
| 6 | same | paraphrase | 0.9637 | 0.9540 | SEMANTIC-HIT | Translate "good morning" into Spanish. | How do you say "good morning" in Spanish? |
| 7 | same | paraphrase | 0.9586 | 0.9314 | SEMANTIC-HIT | Who wrote Pride and Prejudice? | Who is the author of Pride and Prejudice? |
| 19 | same | paraphrase | 0.9585 | 0.9411 | SEMANTIC-HIT | How do I undo the last git commit? | How can I undo my most recent git commit? |
| 24 | same | paraphrase | 0.9573 | 0.9070 | SEMANTIC-HIT | List the planets in our solar system. | Name the planets of the solar system. |
| 17 | same | paraphrase | 0.9486 | 0.9405 | MISS | Recommend a good book on machine learning for beginners. | Can you suggest a beginner-friendly machine learning book? |
| 9 | same | paraphrase | 0.9471 | 0.9379 | MISS | Give me a summary of the causes of World War I. | Summarize the causes of the First World War. |
| 5 | same | paraphrase | 0.9436 | 0.9180 | MISS | What is the boiling point of water at sea level? | At sea level, at what temperature does water boil? |
| 20 | same | paraphrase | 0.9171 | 0.8895 | MISS | What is the population of Japan? | How many people live in Japan? |
| 18 | same | paraphrase | 0.9166 | 0.9253 | MISS | Why is the sky blue? | What makes the sky appear blue? |
| 3 | same | paraphrase | 0.9117 | 0.8916 | MISS | Explain what a circuit breaker is in software. | Can you explain the circuit breaker pattern in software? |
| 21 | same | paraphrase | 0.9117 | 0.9103 | MISS | How long should I boil an egg for a soft yolk? | For a soft-boiled egg, how many minutes should I boil it? |
| 23 | same | paraphrase | 0.9104 | 0.8912 | MISS | What is the refund policy for cancelled orders? | What's your refund policy if I cancel my order? |
| 12 | same | paraphrase | 0.9097 | 0.8864 | MISS | Convert 100 degrees Fahrenheit to Celsius. | What is 100 °F in Celsius? |
| 16 | same | paraphrase | 0.8789 | 0.8827 | MISS | What is the time complexity of binary search? | What's the big-O complexity of binary search? |

## Reproduce

```sh
make up
make semantic-eval
```
