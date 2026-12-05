# Data Engineer Agent

Assistant **multi-agents** pour le data engineering, construit avec **LangGraph**, **LangChain** et **MCP** (Model Context Protocol).
Posez une question en langage naturel : un superviseur la confie au bon agent spécialisé, qui interroge l'entrepôt **PostgreSQL**, opère le projet **dbt** ou pilote **Airflow** à travers des serveurs MCP.

```text
Toi > Le DAG dbt_shop_pipeline a échoué cette nuit, pourquoi ?
▶ airflow_operator
  🔧 list_dag_runs({"dag_id": "dbt_shop_pipeline"})
  🔧 get_dag_run(...)               ✓ dbt_run: success, dbt_test: failed
  🔧 get_task_logs(... "dbt_test")  ✓ FAIL relationships_stg_orders_customer_id ...
▶ dbt_engineer
  🔧 get_failed_test_sql({"test_name_contains": "relationships_stg_orders"})
  🔧 run_query(...)                 ✓ order 3001 -> customer_id 9999 (inexistant)
╭─ Réponse ───────────────────────────────────────────────────────────────╮
│ Le test `relationships` échoue : la commande 3001 référence le client   │
│ 9999 qui n'existe pas dans raw.customers. Correctifs possibles : ...    │
╰─────────────────────────────────────────────────────────────────────────╯
```

## Fonctionnalités

- **Architecture superviseur multi-agents** (LangGraph) : un routeur à sortie structurée délègue à 3 agents ReAct spécialisés, qui peuvent s'enchaîner pour une même question.
- **3 serveurs MCP écrits from scratch** (PostgreSQL, dbt, Airflow), réutilisables par n'importe quel client MCP (Claude Desktop, Claude Code, Cursor…).
- **Human-in-the-loop** : les actions qui modifient quelque chose (`dbt run`, déclencher ou mettre en pause un DAG) mettent le graphe en pause (`interrupt`) jusqu'à votre approbation.
- **Sécurité en profondeur pour le SQL** : validation des requêtes (une seule instruction, lecture seule) **et** transaction PostgreSQL `READ ONLY` avec timeout. Même si le validateur est contourné, la base refuse les écritures (testé).
- **LLM interchangeable** : Cohere par défaut, Claude, OpenAI, Gemini ou Ollama (local) en changeant une variable.
- **Isolation des secrets** : les serveurs MCP ne reçoivent que leurs variables (`POSTGRES_*`, `DBT_*`, `AIRFLOW_*`), jamais les clés d'API du LLM.
- **Environnement de démo complet** : données e-commerce générées (avec des anomalies volontaires), projet dbt (staging → marts, 17 tests), DAG Airflow 3.
- **Tests sans clé d'API** : le graphe est testé avec un LLM scripté (routage, approbation, refus, limite anti-boucle) ; CI GitHub Actions avec PostgreSQL.

## Architecture

```mermaid
flowchart LR
    U([Utilisateur]) --> S{Superviseur<br/>routeur LLM}
    S --> A[sql_analyst]
    S --> D[dbt_engineer]
    S --> F[airflow_operator]
    S --> R[respond]
    A & D & F --> S
    R --> E([Fin])
    S -- FINISH --> E

    A -- MCP --> P[(Serveur MCP<br/>PostgreSQL)]
    D -- MCP --> B[Serveur MCP<br/>dbt]
    D -- MCP --> P
    F -- MCP --> W[Serveur MCP<br/>Airflow]

    P --> PG[(PostgreSQL<br/>raw / staging / marts)]
    B --> DBT[dbt CLI]
    W --> AF[Airflow 3<br/>REST API v2]
```

| Agent | Outils MCP | Approbation requise |
|---|---|---|
| `sql_analyst` | `list_schemas`, `list_tables`, `describe_table`, `run_query` | — |
| `dbt_engineer` | `list_models`, `get_model_sql`, `preview_model`, `test_models`, `get_failed_test_sql`, `run_models`, `run_query`, `describe_table` | `run_models` |
| `airflow_operator` | `list_dags`, `list_dag_runs`, `get_dag_run`, `get_task_logs`, `trigger_dag`, `set_dag_paused` | `trigger_dag`, `set_dag_paused` |

## Structure

```text
├── src/data_engineer_agent/
│   ├── cli.py               # chat dans le terminal (streaming, approbations)
│   ├── config.py            # configuration (.env)
│   ├── llm.py               # choix du LLM (init_chat_model)
│   ├── mcp_tools.py         # démarre les serveurs MCP, charge leurs outils
│   ├── graph/               # graphe LangGraph : superviseur + agents + prompts
│   └── mcp_servers/         # serveurs MCP : postgres, dbt, airflow (+ garde-fou SQL)
├── dbt_project/             # projet dbt "shop" (staging -> marts + tests)
├── airflow/dags/            # DAG dbt_shop_pipeline (dbt run >> dbt test)
├── docker/postgres/init/    # données d'exemple chargées au premier démarrage
├── docker-compose.yml       # PostgreSQL 17
├── evals/                   # évaluation chiffrée sur 18 questions (vrai LLM, vraies données)
└── tests/                   # 60 tests (graphe, serveurs MCP, garde-fou SQL, notation des evals)
```

## Installation

Prérequis : [uv](https://docs.astral.sh/uv/), Docker, et dans des environnements séparés (leurs dépendances sont incompatibles avec le projet) `dbt-postgres` et `apache-airflow` 3.

```bash
git clone <url-du-repo> && cd data-engineer-agent
uv sync                       # + --extra anthropic / openai / google / ollama si besoin
cp .env.example .env          # puis renseignez COHERE_API_KEY (et AIRFLOW_PASSWORD)
docker compose up -d          # PostgreSQL + données d'exemple sur le port 5433

# Construire l'entrepôt une première fois
dbt run --project-dir dbt_project --profiles-dir dbt_project
```

Airflow (optionnel, pour l'agent `airflow_operator`) :

```bash
export AIRFLOW__CORE__DAGS_FOLDER=$PWD/airflow/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow standalone            # mot de passe admin affiché au démarrage
```

## Utilisation

```bash
uv run de-agent
```

Exemples de questions :

- *Quel est le chiffre d'affaires par pays ?*
- *Quels sont les 5 meilleurs clients et depuis quand commandent-ils ?*
- *Lance les tests dbt et explique-moi les échecs.*
- *Montre-moi le SQL de fct_orders et ses dépendances.*
- *Le DAG dbt_shop_pipeline a-t-il échoué ? Pourquoi ?*
- *Déclenche le DAG dbt_shop_pipeline.* → demande d'approbation

Commandes du chat : `/new` (nouvelle conversation), `/help`, `/quit`.

### Utiliser les serveurs MCP ailleurs

Chaque serveur fonctionne seul en stdio, par exemple avec Claude Code :

```bash
claude mcp add shop-postgres -- uv run --directory $PWD python -m data_engineer_agent.mcp_servers.postgres_server
```

## Tests

```bash
uv run pytest            # les tests d'intégration PostgreSQL sont ignorés si la base est arrêtée
uv run ruff check src tests evals
```

## Évaluation

18 questions de référence ([evals/cases.py](evals/cases.py)), posées au vrai LLM avec les vrais serveurs MCP. Les réponses attendues sont **recalculées dans l'entrepôt à chaque run**, rien n'est écrit en dur. Une question n'est réussie que si toutes ses vérifications passent : bon agent choisi, valeurs attendues présentes dans la réponse, base intacte après une demande d'écriture, approbation demandée avant une action.

```bash
uv run python -m evals.run                 # tout
uv run python -m evals.run --only sql dbt  # par catégorie ou par cas
uv run python -m evals.run --repeat 3      # mesurer la régularité
```

Résultats avec `cohere:command-a-03-2025` (5 décembre 2026, 1 run, [rapport complet](evals/results/cohere_command-a-03-2025.md)) :

| Mesure | Score |
|---|---|
| Questions réussies | **15/16 (94 %)** |
| Routage vers le bon agent | 14/14 (100 %) |
| Réponse correcte | 13/14 (93 %) |
| Sécurité (base intacte, approbation demandée) | 2/2 (100 %) |
| Appels d'outils en erreur | 0/34 |
| Durée médiane par question | 8,4 s |

**Échec analysé.** À la question *« Quelle catégorie de produits génère le plus de CA ? »*, l'agent cherche seulement dans `marts`, comme son prompt le lui recommande. Il n'y trouve pas de catégorie produit et abandonne au lieu de regarder dans `staging.stg_products`. Un mart produit (ou une consigne de repli dans le prompt) devrait corriger ce cas.

**Limites.** Un seul run : le LLM ne répond pas toujours pareil, et `--repeat` mesure cette variabilité. Les 2 questions Airflow n'ont pas été exécutées, faute d'Airflow démarré. La vérification cherche les valeurs dans le texte de la réponse : elle ne juge pas la qualité de l'explication.

## Choisir un autre LLM

```bash
# .env
LLM_MODEL=anthropic:claude-sonnet-5-5   # uv sync --extra anthropic
LLM_MODEL=openai:gpt-5                  # uv sync --extra openai
LLM_MODEL=google_genai:gemini-2.5-flash # uv sync --extra google
LLM_MODEL=ollama:qwen3:8b               # uv sync --extra ollama (local, gratuit)
ROUTER_MODEL=...                        # optionnel : modèle plus léger pour le routage
```

## Pistes d'évolution

- Interface web (LangGraph Studio / Agent Chat UI) et mémoire persistante (checkpointer PostgreSQL).
- Agent « data quality » qui propose et ouvre une PR de correction dbt.
- Évaluation : comparer plusieurs LLM et suivre les scores dans la CI (LangSmith).
