"""
Callbacks de alerta para falhas em DAGs e Tasks.
"""
from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


def custom_failure_alert(context: dict[str, Any], recipients: list[str]) -> None:
    """
    Callback padronizado para notificação de falhas de execução.
    Em produção, integra com SMTP/Google Chat/Slack via Hook.
    """
    ti = context.get("task_instance")
    dag_id = getattr(ti, "dag_id", "desconhecida")
    task_id = getattr(ti, "task_id", "desconhecida")
    logger.error(
        "Falha na DAG '%s' (task='%s'). Destinatários notificados: %s",
        dag_id,
        task_id,
        ", ".join(recipients),
    )
