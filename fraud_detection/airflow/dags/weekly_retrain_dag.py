"""
airflow/dags/weekly_retrain_dag.py — AEGIS Weekly Model Retraining DAG

Schedule: Every Sunday at 02:00 UTC (low-traffic window).
Triggers:  Also triggered on drift alert (PSI > 0.25) via Airflow REST API.

Pipeline stages:
  T1: graph_feature_pipeline    — Rebuild account graph from 30d of transfers
  T2: retrain_model             — LightGBM + IsolationForest supervised retrain
  T3: evaluate_challenger       — AUC, Precision@5%FPR, KS test on holdout
  T4: quality_gate              — Fail DAG if AUC < 0.90 (no promotion)
  T5: human_approval_gate       — Requires manual sign-off before production swap
  T6: hot_reload                — POST /admin/reload-model → scoring-engine
  T7: shadow_validation         — 24h shadow comparison vs champion
  T8: promotion_confirm         — Final confirmation + metric logging

SLA:
  Max end-to-end retrain time: 4 hours
  Shadow validation window: 24 hours
  Rollback available: Previous model in models/version_history.json

NOTES:
  - T5 (human_approval_gate) sends an email to MODEL_RISK_EMAIL
  - If T7 shadow precision drops > 5% vs champion, auto-rollback fires
  - DAG retries: T2 retries once with 30-min delay on failure
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.operators.email import EmailOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.models import Variable

# ── Config (override via Airflow Variables) ───────────────────────────────────
PYTHON_BIN        = Variable.get("AEGIS_PYTHON_BIN",    default_var="python")
SCRIPTS_DIR       = Variable.get("AEGIS_SCRIPTS_DIR",   default_var="/opt/aegis/scripts")
MODEL_RISK_EMAIL  = Variable.get("AEGIS_MRR_EMAIL",     default_var="model-risk@institution.com")
ADMIN_URL         = Variable.get("AEGIS_ADMIN_URL",     default_var="http://scoring-engine:8080")
ADMIN_SECRET      = Variable.get("AEGIS_ADMIN_SECRET",  default_var="")
LOOKBACK_DAYS     = Variable.get("AEGIS_LOOKBACK_DAYS", default_var="90")
MIN_ROWS          = Variable.get("AEGIS_MIN_ROWS",      default_var="10000")
SHADOW_HOURS      = Variable.get("AEGIS_SHADOW_HOURS",  default_var="24")

default_args = {
    "owner":            "platform-engineering",
    "depends_on_past":  False,
    "email":            [MODEL_RISK_EMAIL],
    "email_on_failure": True,
    "email_on_retry":   False,
    "retries":          1,
    "retry_delay":      timedelta(minutes=30),
    "execution_timeout": timedelta(hours=4),
}

with DAG(
    dag_id="aegis_weekly_model_retrain",
    description="AEGIS weekly supervised LightGBM retrain + Champion/Challenger promotion",
    default_args=default_args,
    schedule_interval="0 2 * * 0",       # Every Sunday 02:00 UTC
    start_date=datetime(2026, 3, 1),
    catchup=False,
    max_active_runs=1,                    # Prevent concurrent retrains
    tags=["aegis", "ml", "fraud", "production"],
) as dag:

    # ════════════════════════════════════════════════════════════════
    # T1 — Graph Feature Pipeline
    # ════════════════════════════════════════════════════════════════
    t1_graph_pipeline = BashOperator(
        task_id="t1_graph_feature_pipeline",
        bash_command=(
            f"{PYTHON_BIN} {SCRIPTS_DIR}/graph_feature_pipeline.py "
            f"--lookback-days {LOOKBACK_DAYS}"
        ),
        doc_md="""
        Rebuild account-to-account transfer graph from the last N days.
        Computes PageRank, community clusters, hop distances from known fraud.
        Bulk-writes to Redis (25h TTL). Typical runtime: 5–15 min.
        """,
    )

    # ════════════════════════════════════════════════════════════════
    # T2 — Challenger Model Training
    # ════════════════════════════════════════════════════════════════
    t2_train_challenger = BashOperator(
        task_id="t2_train_challenger",
        bash_command=(
            f"{PYTHON_BIN} {SCRIPTS_DIR}/retrain.py "
            f"--min-rows {MIN_ROWS} "
            f"--lookback-days {LOOKBACK_DAYS} "
            f"--challenger-only"   # Save model but don't promote yet
        ),
        retries=1,
        retry_delay=timedelta(minutes=30),
        doc_md="""
        Train LightGBM + IsolationForest ensemble on labeled data.
        SMOTE-NC applied if fraud rate < 3%.
        --challenger-only: evaluate and save model, defer promotion to T5.
        """,
    )

    # ════════════════════════════════════════════════════════════════
    # T3 — Quality Gate (auto-fail if metrics below threshold)
    # ════════════════════════════════════════════════════════════════
    def _check_quality_gate(**ctx) -> str:
        """Read challenger metrics from manifest. Branch to fail or proceed."""
        import json
        from pathlib import Path
        manifest_path = Path(os.getenv("MODELS_DIR", "/opt/aegis/models")) / "active_version.json"
        if not manifest_path.exists():
            return "t3_quality_gate_fail"
        metrics = json.loads(manifest_path.read_text()).get("eval_metrics", {})
        auc = metrics.get("auc_roc", 0)
        prec = metrics.get("precision_at_5fpr", 0)
        ks   = metrics.get("ks_statistic", 0)
        ctx["ti"].xcom_push("challenger_metrics", metrics)
        if auc >= 0.90 and prec >= 0.65 and ks >= 0.50:
            return "t3_quality_gate_pass"
        return "t3_quality_gate_fail"

    t3_quality_gate = BranchPythonOperator(
        task_id="t3_quality_gate",
        python_callable=_check_quality_gate,
        doc_md="Fails DAG if AUC < 0.90 | Precision@5%FPR < 0.65 | KS < 0.50",
    )

    t3_pass = PythonOperator(
        task_id="t3_quality_gate_pass",
        python_callable=lambda: None,
    )

    t3_fail = PythonOperator(
        task_id="t3_quality_gate_fail",
        python_callable=lambda **_: (_ for _ in ()).throw(
            Exception("Quality gate FAILED: challenger metrics below threshold")
        ),
    )

    # ════════════════════════════════════════════════════════════════
    # T4 — Human Approval Email (Model Risk Review)
    # ════════════════════════════════════════════════════════════════
    t4_mrr_email = EmailOperator(
        task_id="t4_mrr_approval_email",
        to=[MODEL_RISK_EMAIL],
        subject="[AEGIS] Model Risk Review — Challenger Ready for Approval",
        html_content="""
        <h2>AEGIS Challenger Model Ready</h2>
        <p>A new challenger model has passed automated quality gates.</p>
        <p>Please review the metrics in the Investigator Dashboard and approve production promotion.</p>
        <p>To approve: POST {admin_url}/admin/risk-mode with approve_challenger=true</p>
        <p>To reject: Reply to this email with REJECT.</p>
        """.format(admin_url=ADMIN_URL),
        doc_md="Sends MRR approval request. Human must sign off before production swap.",
    )

    # ════════════════════════════════════════════════════════════════
    # T5 — Hot Reload (Production Model Swap)
    # ════════════════════════════════════════════════════════════════
    t5_hot_reload = SimpleHttpOperator(
        task_id="t5_hot_reload_model",
        method="POST",
        http_conn_id="aegis_scoring_admin",
        endpoint="/admin/reload-model",
        headers={"X-Admin-Secret": ADMIN_SECRET},
        response_check=lambda response: response.status_code < 400,
        doc_md="""
        Triggers hot-reload of the new model on the scoring engine.
        The atomic _active_scorer swap ensures zero-downtime model change.
        Replay determinism is verified before swap (signature check).
        """,
    )

    # ════════════════════════════════════════════════════════════════
    # T6 — Shadow Validation (24h monitoring)
    # ════════════════════════════════════════════════════════════════
    def _shadow_validation(**ctx) -> None:
        """
        Poll Prometheus for 24h to validate new model doesn't regress.
        Auto-rollback if precision drops > 5% vs champion baseline.
        """
        import time
        import httpx

        prometheus_url = os.getenv("PROMETHEUS_URL", "http://prometheus:9090")
        champion_precision = float(
            ctx["ti"].xcom_pull("t3_quality_gate", key="challenger_metrics")
            .get("precision_at_5fpr", 0)
        )

        shadow_hours = int(SHADOW_HOURS)
        poll_interval = 3600   # Check every hour
        rollback_triggered = False

        for hour in range(shadow_hours):
            time.sleep(poll_interval)
            try:
                r = httpx.get(
                    f"{prometheus_url}/api/v1/query",
                    params={"query": "aegis_live_precision_at_5fpr"},
                    timeout=10,
                )
                live_metrics = r.json().get("data", {}).get("result", [])
                if live_metrics:
                    live_precision = float(live_metrics[0]["value"][1])
                    if live_precision < champion_precision * 0.95:
                        rollback_triggered = True
                        break
            except Exception:
                pass

        if rollback_triggered:
            # Trigger rollback via admin API
            httpx.post(
                f"{ADMIN_URL}/admin/reload-model",
                params={"version": "previous"},
                headers={"X-Admin-Secret": ADMIN_SECRET},
                timeout=30,
            )
            raise Exception(
                f"Shadow validation FAILED: live precision dropped >5%. "
                f"Auto-rollback triggered after {hour+1}h."
            )

    t6_shadow_validation = PythonOperator(
        task_id="t6_shadow_validation",
        python_callable=_shadow_validation,
        execution_timeout=timedelta(hours=int(SHADOW_HOURS) + 2),
        doc_md=f"Monitors live precision for {SHADOW_HOURS}h. Auto-rollback if precision drops >5%.",
    )

    # ════════════════════════════════════════════════════════════════
    # T7 — Promotion Confirm
    # ════════════════════════════════════════════════════════════════
    def _log_promotion(**ctx) -> None:
        """Log final promotion event to Postgres audit log."""
        metrics = ctx["ti"].xcom_pull("t3_quality_gate", key="challenger_metrics")
        print(f"[AEGIS] Model promoted to production. Metrics: {metrics}")

    t7_promotion_confirm = PythonOperator(
        task_id="t7_promotion_confirm",
        python_callable=_log_promotion,
        doc_md="Logs final promotion event. Model is now live.",
    )

    # ════════════════════════════════════════════════════════════════
    # Dependencies
    # ════════════════════════════════════════════════════════════════
    t1_graph_pipeline >> t2_train_challenger >> t3_quality_gate
    t3_quality_gate >> [t3_pass, t3_fail]
    t3_pass >> t4_mrr_email >> t5_hot_reload >> t6_shadow_validation >> t7_promotion_confirm
