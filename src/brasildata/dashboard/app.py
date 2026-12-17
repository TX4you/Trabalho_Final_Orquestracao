"""Dashboard de página única — BrasilData (Streamlit + Plotly).

Consome exclusivamente o PostgreSQL (schemas silver, gold e control),
sem realizar chamadas à API externa do Banco Central.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from sqlalchemy import text
from sqlalchemy.exc import OperationalError, ProgrammingError, SQLAlchemyError

from brasildata.catalog import INDICATORS_CATALOG, REQUIRED_SGS_CODES
from brasildata.config import load_settings
from brasildata.db import create_db_engine

st.set_page_config(
    page_title="BrasilData — Indicadores Econômicos Brasileiros",
    page_icon="📊",
    layout="wide",
)


@st.cache_resource
def _get_engine():
    settings = load_settings()
    return create_db_engine(settings)


@st.cache_data(ttl=60)
def _load_dashboard_data() -> dict[str, Any]:
    """Lê exclusivamente as tabelas persistidas no PostgreSQL."""
    engine = _get_engine()
    with engine.connect() as conn:
        latest_df = pd.read_sql_query(
            text(
                """
                SELECT
                    sgs_code, indicator_name, reference_date, latest_value,
                    previous_reference_date, previous_value, delta_abs, delta_pct,
                    unit, periodicity, source_name, execution_mode, updated_at
                FROM gold.latest_indicators
                ORDER BY sgs_code
                """
            ),
            conn,
        )
        monthly_df = pd.read_sql_query(
            text(
                """
                SELECT
                    sgs_code, reference_month, indicator_name, unit, periodicity,
                    aggregation_method, period_status, is_partial_month,
                    consolidated_value, avg_value, min_value, max_value,
                    mom_variation_abs, mom_variation_pct,
                    observations_count, last_reference_date,
                    source_name, execution_mode
                FROM gold.monthly_indicators
                ORDER BY reference_month DESC, sgs_code ASC
                """
            ),
            conn,
        )
        silver_df = pd.read_sql_query(
            text(
                """
                SELECT
                    sgs_code, reference_date, indicator_name, value, unit,
                    periodicity, execution_mode
                FROM silver.indicators
                ORDER BY sgs_code ASC, reference_date ASC
                """
            ),
            conn,
        )
        runs_df = pd.read_sql_query(
            text(
                """
                SELECT
                    run_id, flow_name, execution_mode, status,
                    started_at, finished_at, duration_seconds,
                    window_start, window_end,
                    bronze_rows_read, bronze_rows_inserted,
                    silver_rows_accepted, silver_rows_rejected,
                    silver_rows_inserted, silver_rows_updated,
                    gold_monthly_rows_upserted, gold_latest_rows_upserted,
                    source_metadata, error_message
                FROM control.pipeline_runs
                ORDER BY started_at DESC
                LIMIT 10
                """
            ),
            conn,
        )
        last_success_row = conn.execute(
            text(
                """
                SELECT finished_at, execution_mode
                FROM control.pipeline_runs
                WHERE status = 'SUCCESS'
                ORDER BY finished_at DESC NULLS LAST
                LIMIT 1
                """
            )
        ).first()

    return {
        "latest": latest_df,
        "monthly": monthly_df,
        "silver": silver_df,
        "runs": runs_df,
        "last_success_at": last_success_row[0] if last_success_row else None,
        "last_success_mode": last_success_row[1] if last_success_row else None,
    }


def _fmt_dt_local(value: Any, tz_name: str) -> str:
    if value is None or pd.isna(value):
        return "—"
    if isinstance(value, pd.Timestamp):
        dt = value.to_pydatetime()
    elif isinstance(value, datetime):
        dt = value
    else:
        return str(value)
    if dt.tzinfo is not None:
        dt = dt.astimezone(ZoneInfo(tz_name))
    return dt.strftime("%d/%m/%Y %H:%M:%S")


def _fmt_date(value: Any) -> str:
    if value is None or pd.isna(value):
        return "—"
    if isinstance(value, pd.Timestamp):
        return value.strftime("%d/%m/%Y")
    if isinstance(value, (date, datetime)):
        return value.strftime("%d/%m/%Y")
    return str(value)


def _fmt_value(value: Any, decimals: int = 4) -> str:
    if value is None or pd.isna(value):
        return "—"
    return f"{float(value):.{decimals}f}"


def _decimals_for_indicator(sgs_code: int) -> int:
    if sgs_code in (1, 12):
        return 4
    return 2


def _effective_data_provenance(latest_df: pd.DataFrame, monthly_df: pd.DataFrame) -> str:
    """Determina a origem efetiva dos dados apresentados (separada do modo da última execução)."""
    modes: set[str] = set()
    if not latest_df.empty and "execution_mode" in latest_df.columns:
        modes.update(latest_df["execution_mode"].dropna().astype(str).str.upper().tolist())
    if not monthly_df.empty and "execution_mode" in monthly_df.columns:
        modes.update(monthly_df["execution_mode"].dropna().astype(str).str.upper().tolist())
    if not modes:
        return "INDISPONÍVEL"
    if "MIXED" in modes or ({"LIVE", "OFFLINE"}.issubset(modes)):
        return "MIXED"
    if modes == {"LIVE"}:
        return "LIVE"
    return "OFFLINE"


def _format_variation(row: pd.Series, decimals: int) -> str | None:
    delta_abs = row.get("delta_abs")
    delta_pct = row.get("delta_pct")
    sgs_code = int(row["sgs_code"])
    if delta_abs is None or pd.isna(delta_abs):
        return None
    if sgs_code == 1 and delta_pct is not None and not pd.isna(delta_pct):
        return f"{float(delta_abs):+.{decimals}f} R$ ({float(delta_pct):+.2f}%)"
    return f"{float(delta_abs):+.{decimals}f} p.p."


def _format_monthly_variation(row: pd.Series) -> str:
    mom_abs = row.get("mom_variation_abs")
    mom_pct = row.get("mom_variation_pct")
    if mom_abs is None or pd.isna(mom_abs):
        return "—"
    sgs_code = int(row["sgs_code"])
    dec = _decimals_for_indicator(sgs_code)
    if sgs_code == 1 and mom_pct is not None and not pd.isna(mom_pct):
        return f"{float(mom_abs):+.{dec}f} R$ ({float(mom_pct):+.2f}%)"
    return f"{float(mom_abs):+.{dec}f} p.p."


def _highlight_partial_rows(row: pd.Series) -> list[str]:
    status = str(row.get("Status do período", ""))
    if status == "PARTIAL":
        return ["background-color: rgba(255, 193, 7, 0.18)"] * len(row)
    if status == "UNCONFIRMED":
        return ["background-color: rgba(255, 87, 34, 0.16)"] * len(row)
    return [""] * len(row)


def main() -> None:
    settings = load_settings()

    header_left, header_right = st.columns([5, 1])
    with header_left:
        st.title("BrasilData — Indicadores Econômicos Brasileiros")
        st.caption(
            "Monitoramento analítico em Arquitetura Medalhão (Bronze → Silver → Gold) "
            "com dados públicos do Banco Central do Brasil (SGS)."
        )
    with header_right:
        st.write("")
        if st.button("Atualizar dados", use_container_width=True):
            _load_dashboard_data.clear()
            st.rerun()

    try:
        data = _load_dashboard_data()
    except OperationalError:
        st.error(
            "Banco de dados temporariamente indisponível. "
            "Verifique se o serviço PostgreSQL está saudável e clique em 'Atualizar dados'."
        )
        return
    except ProgrammingError:
        st.info(
            "As tabelas do pipeline ainda estão sendo inicializadas pelo serviço `pipeline-runner`. "
            "Aguarde alguns instantes e clique em 'Atualizar dados'."
        )
        return
    except SQLAlchemyError:
        st.error(
            "Não foi possível consultar os dados persistidos no momento. "
            "Tente novamente clicando em 'Atualizar dados'."
        )
        return

    latest_df: pd.DataFrame = data["latest"]
    monthly_df: pd.DataFrame = data["monthly"]
    silver_df: pd.DataFrame = data["silver"]
    runs_df: pd.DataFrame = data["runs"]

    # Banner claro de proveniência separando modo da última execução vs origem efetiva dos dados
    last_run_mode = (
        str(runs_df.iloc[0]["execution_mode"]).upper()
        if not runs_df.empty
        else "NENHUMA EXECUÇÃO"
    )
    effective_origin = _effective_data_provenance(latest_df, monthly_df)

    if effective_origin == "OFFLINE":
        st.warning(
            f"**Origem efetiva dos dados: OFFLINE (amostra histórica real)** | "
            f"Modo da última execução: **{last_run_mode}**. "
            "Os valores exibidos correspondem a uma amostra histórica coletada previamente "
            "e não representam atualização em tempo real."
        )
    elif effective_origin == "MIXED":
        st.warning(
            f"**Origem efetiva dos dados: MISTA (LIVE + OFFLINE)** | "
            f"Modo da última execução: **{last_run_mode}**. "
            "Consulte a coluna 'Origem dos dados' na tabela mensal para identificar a procedência."
        )
    elif effective_origin == "LIVE":
        st.success(
            f"**Origem efetiva dos dados: LIVE (API pública BCB SGS)** | "
            f"Modo da última execução: **{last_run_mode}**."
        )

    if latest_df.empty and silver_df.empty:
        if not runs_df.empty and str(runs_df.iloc[0]["status"]).upper() == "RUNNING":
            st.info(
                "A primeira execução do pipeline está em andamento. "
                "Aguarde a conclusão e clique em 'Atualizar dados'."
            )
        else:
            st.info(
                "Ainda não há indicadores persistidos. Aguarde a carga inicial automática ou "
                "dispare uma execução manual pela interface do Prefect."
            )

    # -------------------------------------------------------------------------
    # Seção 1 — Indicadores principais (5 cards)
    # -------------------------------------------------------------------------
    st.subheader("1. Indicadores Principais")
    latest_by_code = {int(r["sgs_code"]): r for _, r in latest_df.iterrows()}
    cols = st.columns(len(REQUIRED_SGS_CODES))

    for col, code in zip(cols, REQUIRED_SGS_CODES):
        spec = INDICATORS_CATALOG[code]
        row = latest_by_code.get(code)
        with col:
            if row is None:
                st.metric(label=f"{spec.name} ({spec.unit})", value="Sem dados")
                st.caption("Ref.: — | Sem observações")
            else:
                dec = _decimals_for_indicator(code)
                val_str = f"{_fmt_value(row['latest_value'], dec)} {row['unit']}"
                delta_str = _format_variation(row, dec)
                st.metric(
                    label=f"{spec.name}",
                    value=val_str,
                    delta=delta_str,
                )
                st.caption(
                    f"Ref.: {_fmt_date(row['reference_date'])} | "
                    f"Origem: {row['execution_mode']}"
                )

    st.divider()

    # -------------------------------------------------------------------------
    # Seção 2 — Evolução histórica (1 indicador por vez, sem misturar unidades)
    # -------------------------------------------------------------------------
    st.subheader("2. Evolução Histórica")
    if silver_df.empty:
        st.info("Sem série histórica disponível na camada Silver até o momento.")
    else:
        available_codes = [
            c for c in REQUIRED_SGS_CODES if c in set(silver_df["sgs_code"].astype(int).tolist())
        ]
        if not available_codes:
            st.info("Nenhum indicador do catálogo possui registros históricos disponíveis.")
        else:
            filter_col1, filter_col2 = st.columns([2, 3])
            with filter_col1:
                selected_code = st.selectbox(
                    "Indicador",
                    options=available_codes,
                    format_func=lambda c: f"{INDICATORS_CATALOG[c].name} (SGS {c} — {INDICATORS_CATALOG[c].unit})",
                )

            ind_df = silver_df[silver_df["sgs_code"] == selected_code].copy()
            ind_df["reference_date"] = pd.to_datetime(ind_df["reference_date"]).dt.date
            min_d = ind_df["reference_date"].min()
            max_d = ind_df["reference_date"].max()

            with filter_col2:
                selected_range = st.date_input(
                    "Período",
                    value=(min_d, max_d),
                    min_value=min_d,
                    max_value=max_d,
                )

            if isinstance(selected_range, tuple) and len(selected_range) == 2:
                start_d, end_d = selected_range
            else:
                start_d, end_d = min_d, max_d

            filtered_df = ind_df[
                (ind_df["reference_date"] >= start_d) & (ind_df["reference_date"] <= end_d)
            ]

            if filtered_df.empty:
                st.warning("Não há observações para o indicador e período selecionados.")
            else:
                spec = INDICATORS_CATALOG[selected_code]
                dec = _decimals_for_indicator(selected_code)
                fig = go.Figure()
                fig.add_trace(
                    go.Scatter(
                        x=filtered_df["reference_date"],
                        y=filtered_df["value"].astype(float),
                        mode="lines+markers",
                        name=spec.name,
                        hovertemplate=(
                            "Data: %{x|%d/%m/%Y}<br>"
                            f"Valor: %{{y:.{dec}f}} {spec.unit}<extra></extra>"
                        ),
                    )
                )
                fig.update_layout(
                    title=f"{spec.name} ({spec.unit})",
                    xaxis_title="Data de referência",
                    yaxis_title=spec.unit,
                    hovermode="x unified",
                    height=380,
                    margin=dict(l=20, r=20, t=50, b=20),
                )
                st.plotly_chart(fig, use_container_width=True)

    st.divider()

    # -------------------------------------------------------------------------
    # Seção 3 — Consolidação mensal
    # -------------------------------------------------------------------------
    st.subheader("3. Consolidação Mensal")
    if monthly_df.empty:
        st.info("Sem consolidações mensais disponíveis na camada Gold até o momento.")
    else:
        ind_filter_options = ["Todos"] + [
            f"{INDICATORS_CATALOG[c].name} (SGS {c})" for c in REQUIRED_SGS_CODES
        ]
        chosen_monthly_filter = st.selectbox(
            "Filtrar consolidação mensal por indicador",
            options=ind_filter_options,
            index=0,
        )
        m_df = monthly_df.copy()
        if chosen_monthly_filter != "Todos":
            code_str = chosen_monthly_filter.split("SGS ")[-1].rstrip(")")
            m_df = m_df[m_df["sgs_code"] == int(code_str)]

        display_rows = []
        for _, r in m_df.iterrows():
            dec = _decimals_for_indicator(int(r["sgs_code"]))
            ref_m = pd.to_datetime(r["reference_month"]).strftime("%Y-%m")
            display_rows.append(
                {
                    "Indicador": r["indicator_name"],
                    "Mês de referência": ref_m,
                    "Valor consolidado": _fmt_value(r["consolidated_value"], dec),
                    "Unidade": r["unit"],
                    "Método de agregação": r["aggregation_method"],
                    "Variação mensal": _format_monthly_variation(r),
                    "Observações": int(r["observations_count"]),
                    "Status do período": r["period_status"],
                    "Origem dos dados": r["execution_mode"],
                }
            )

        table_df = pd.DataFrame(display_rows)
        st.dataframe(
            table_df.style.apply(_highlight_partial_rows, axis=1),
            use_container_width=True,
            hide_index=True,
        )
        st.caption(
            "Legenda de status: COMPLETE = cobertura mensal confirmada | "
            "PARTIAL = mês em andamento ou início truncado (destaque amarelo) | "
            "UNCONFIRMED = lacuna relevante detectada sem calendário externo (destaque laranja)."
        )

    st.divider()

    # -------------------------------------------------------------------------
    # Seção 4 — Status do pipeline
    # -------------------------------------------------------------------------
    st.subheader("4. Status do Pipeline")
    if runs_df.empty:
        st.info("Nenhuma execução registrada em `control.pipeline_runs` até o momento.")
    else:
        latest_run = runs_df.iloc[0]
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Status da última execução", str(latest_run["status"]))
        c2.metric("Modo da última execução", str(latest_run["execution_mode"]))
        dur_val = latest_run["duration_seconds"]
        c3.metric(
            "Duração",
            f"{float(dur_val):.2f}s" if dur_val is not None and not pd.isna(dur_val) else "Em andamento",
        )
        c4.metric(
            "Última execução bem-sucedida",
            _fmt_dt_local(data["last_success_at"], settings.timezone),
        )

        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Início da última execução", _fmt_dt_local(latest_run["started_at"], settings.timezone))
        m2.metric("Registros processados (Bronze)", int(latest_run["bronze_rows_read"]))
        m3.metric("Registros inseridos (Bronze)", int(latest_run["bronze_rows_inserted"]))
        m4.metric("Registros rejeitados (Silver)", int(latest_run["silver_rows_rejected"]))

        if latest_run["error_message"]:
            st.error(f"Erro registrado na última execução: {latest_run['error_message']}")

        history_rows = []
        for _, r in runs_df.iterrows():
            dur = r["duration_seconds"]
            history_rows.append(
                {
                    "Início": _fmt_dt_local(r["started_at"], settings.timezone),
                    "Status": r["status"],
                    "Modo": r["execution_mode"],
                    "Duração (s)": f"{float(dur):.2f}" if dur is not None and not pd.isna(dur) else "—",
                    "Bronze lidos": int(r["bronze_rows_read"]),
                    "Bronze inseridos": int(r["bronze_rows_inserted"]),
                    "Silver aceitos": int(r["silver_rows_accepted"]),
                    "Silver rejeitados": int(r["silver_rows_rejected"]),
                    "Gold mensal": int(r["gold_monthly_rows_upserted"]),
                }
            )
        st.caption("Histórico resumido das últimas 10 execuções")
        st.dataframe(pd.DataFrame(history_rows), use_container_width=True, hide_index=True)


if __name__ == "__main__":
    main()

