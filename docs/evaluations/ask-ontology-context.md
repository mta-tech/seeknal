# Hosted Seeknal Ask ontology evaluation

On the hosted model configured for Seeknal Ask, ontology context improved answer correctness, primarily on single-table business terms. It also reduced model tool rounds from 219 to 90 and estimated inference cost by 42.5%.

## Design

On 2026-11-29 the project’s provider configuration resolved to `qwen3.6-plus` at Alibaba Cloud’s international DashScope endpoint. Every measured response reported the requested model. The evaluation used 30 frozen synthetic questions, six per category, on three dataset/model seed pairs (1729/17, 2718/43, 3141/89), with temperature zero. Each question used the same data, question, model settings and fresh conversation in both arms. Arm order was counterbalanced. The ontology arm added the curated ontology file, its matching instructions and two normal ontology tools when present. No individual component of that bundle was separately randomized.

The runner used the Seeknal Ask agent factory and gateway streaming path. Both arms had the same read-only synthetic schema, project-context and SQL-pair tools. Web, arbitrary code, writes and skill execution were disabled. DuckDB external access was locked after attaching the synthetic PostgreSQL database with a SELECT-only account. Gold answers and oracle SQL stayed outside the model-visible project, apart from the six intentional SQL-pair controls. All 180 runs succeeded. All 489 provider responses had matching provider identity and reconciled token usage. There were zero invalid tool requests.

## Correct answers

| Question group | Matched pairs | Frozen baseline | Frozen ontology | Blinded baseline | Blinded ontology |
|---|---:|---:|---:|---:|---:|
| Single-table business terms | 18 | 1 | 15 | 2 | 15 |
| Aliases | 18 | 2 | 12 | 12 | 12 |
| Multi-table joins | 18 | 0 | 1 | 9 | 12 |
| Exact SQL-pair priority | 18 | 18 | 18 | 18 | 18 |
| Unrelated controls | 18 | 18 | 18 | 18 | 18 |
| **Overall** | **90** | **39 (43.3%)** | **64 (71.1%)** | **59 (65.6%)** | **75 (83.3%)** |

The frozen automatic scorer checks structured SQL-oracle values in free-text answers. A separate audit was added after a preliminary run showed that extra numbers and runner-up labels could cause false negatives. Three independent model reviewers each graded all 60 answers for one seed against the SQL oracle. They received the question, expected result, and answer in blinded order. They did not receive arm identity, tool traces, hints or automatic grades. The secondary rubric permits supporting details when the requested answer is clearly correct. It changed 31 judgments, all from incorrect to correct. This explains why the automatic result overstates alias gains. The secondary review is model judgment rather than human adjudication.

**Paired effect.** The blind review found 16 gains, zero losses, 59 correct in both arms and 15 incorrect in both. All 16 gains were on ontology-targeted questions: 13 single-table term results and three multi-table results. Seven distinct questions improved on at least one seed. Blind-review correct counts by seed were 21→25, 19→25 and 19→25 out of 30. Every targeted ontology question received a matching hint (54/54). None of the 18 unrelated controls received a hint or changed correctness. All 18 exact-pair controls executed their SQL pair first in each arm, including nine ontology runs with a matching hint.

**Where the ontology fell short.** In one synthetic dataset, “total recognized glow” returned 30,011, the amount across all bookings. The oracle required 25,120, the settled amount. The ontology associated the phrase with the amount column and documented status codes, but did not explicitly state that recognized value must exclude pending bookings. Correct vocabulary and join keys alone do not fully specify a measure. The 30 prompts are repeated across seeds and cover one synthetic domain. These results support a pilot finding, not a production-wide accuracy estimate.

## Provider usage and cost

| Total across 90 runs per arm | Baseline | Ontology |
|---|---:|---:|
| Model responses / API round trips | 309 | 180 |
| Model rounds requesting tools | 219 | 90 |
| Tool calls | 331 | 90 |
| SQL calls | 225 | 90 |
| Input tokens | 2,447,527 | 1,453,521 |
| Output tokens, including reasoning | 41,947 | 16,459 |
| Reasoning-token subset | 20,412 | 7,458 |
| Estimated USD | 1.349605 | 0.776138 |

The final comparison used an estimated **$2.125742** at Singapore International synchronous list prices. All requests were in the lower input tier at $0.50 per million input tokens and $3.00 per million output tokens. Provider-reported cache-read and cache-write tokens were zero. The connectivity probe and excluded diagnostic work add $0.585404 in measured list-price cost, bringing the known estimate to **$2.711146**. Interrupted in-flight requests have unknown usage. Account-specific discounts, free quota and invoice totals were unavailable. [Official pricing](https://www.alibabacloud.com/help/en/model-studio/qwen3-6-plus)

## Scope of the evidence

The benchmark ran on the held feature checkout before the port to upstream main.
Both arms included the SQL-pair prematcher. The frozen results cover the combined
ontology feature on that baseline. CI and the focused tests cover this PR’s port.

The dashboard and production customer data were outside the experiment. The raw
paired result had SHA-256
`69a3551f9d9bf61da46e8fa2db9666b97080c1ec9b69750416b525d57198c833`.
