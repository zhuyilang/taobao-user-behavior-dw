"""Idempotently create ADS charts and a complete Superset Dashboard for taobao-dw."""

import json

from superset.app import create_app


DASHBOARD_TITLE = "淘宝用户行为数仓多维分析看板（ADS层）"
DASHBOARD_SLUG = "taobao-dw-ads-overview"


def upsert_slice(db, Slice, admin_user, ds_map, name, table_name, viz_type, params):
    ds = ds_map[table_name]
    params_full = dict(params)
    params_full["datasource"] = f"{ds.id}__table"
    params_full["viz_type"] = viz_type
    slc = db.session.query(Slice).filter_by(slice_name=name).first()
    if slc is None:
        slc = Slice(
            slice_name=name,
            datasource_id=ds.id,
            datasource_type="table",
            viz_type=viz_type,
            params=json.dumps(params_full, ensure_ascii=False),
            owners=[admin_user] if admin_user else [],
        )
        db.session.add(slc)
    else:
        slc.datasource_id = ds.id
        slc.viz_type = viz_type
        slc.params = json.dumps(params_full, ensure_ascii=False)
    db.session.flush()
    return slc


def main() -> None:
    app = create_app()
    with app.app_context():
        from superset.connectors.sqla.models import SqlaTable
        from superset.extensions import db, security_manager
        from superset.models.core import Database
        from superset.models.dashboard import Dashboard
        from superset.models.slice import Slice

        database = db.session.query(Database).filter_by(database_name="taobao_dw_ads").first()
        if database is None:
            raise RuntimeError("Database taobao_dw_ads not found; run register_datasets.py first.")

        ds_map = {
            t.table_name: t
            for t in db.session.query(SqlaTable).filter_by(database_id=database.id).all()
        }
        admin_user = security_manager.find_user(username="admin")

        charts = []

        # 1. Daily PV & UV line chart
        charts.append(
            upsert_slice(
                db,
                Slice,
                admin_user,
                ds_map,
                "每日流量趋势（PV 与 UV）",
                "ads_daily_overview",
                "echarts_timeseries_line",
                {
                    "x_axis": "dt",
                    "time_grain_sqla": "P1D",
                    "metrics": [
                        {
                            "expressionType": "SIMPLE",
                            "column": {"column_name": "pv"},
                            "aggregate": "SUM",
                            "label": "PV（浏览量）",
                        },
                        {
                            "expressionType": "SIMPLE",
                            "column": {"column_name": "uv"},
                            "aggregate": "SUM",
                            "label": "UV（访客数）",
                        },
                    ],
                    "orderby": [["dt", True]],
                    "row_limit": 100,
                    "show_legend": True,
                    "rich_tooltip": True,
                    "markerEnabled": True,
                },
            )
        )

        # 2. Behavior funnel chart
        charts.append(
            upsert_slice(
                db,
                Slice,
                admin_user,
                ds_map,
                "全周期用户行为转化漏斗",
                "ads_funnel_summary",
                "funnel",
                {
                    "groupby": ["behavior_name"],
                    "metric": {
                        "expressionType": "SIMPLE",
                        "column": {"column_name": "user_count"},
                        "aggregate": "SUM",
                        "label": "去重用户数",
                    },
                    "sort_by_metric": True,
                    "row_limit": 10,
                    "show_legend": True,
                    "show_labels": True,
                    "label_type": "key_value_percent",
                    "number_format": ",d",
                },
            )
        )

        # 3. Hourly PV & Buy bar chart
        charts.append(
            upsert_slice(
                db,
                Slice,
                admin_user,
                ds_map,
                "24小时分时段流量分布（PV）",
                "ads_hourly_heatmap",
                "echarts_timeseries_bar",
                {
                    "x_axis": "hr",
                    "metrics": [
                        {
                            "expressionType": "SIMPLE",
                            "column": {"column_name": "pv"},
                            "aggregate": "SUM",
                            "label": "总浏览量(PV)",
                        }
                    ],
                    "groupby": ["time_period"],
                    "stack": "Stack",
                    "x_axis_sort_asc": True,
                    "row_limit": 1000,
                    "show_legend": True,
                    "rich_tooltip": True,
                },
            )
        )

        # 4. User segment pie chart
        charts.append(
            upsert_slice(
                db,
                Slice,
                admin_user,
                ds_map,
                "用户行为价值分层分布",
                "ads_user_segment",
                "pie",
                {
                    "groupby": ["segment"],
                    "metric": {
                        "expressionType": "SQL",
                        "sqlExpression": "COUNT(*)",
                        "label": "用户数",
                    },
                    "row_limit": 20,
                    "show_legend": True,
                    "show_labels": True,
                    "label_type": "key_percent",
                    "donut": True,
                },
            )
        )

        # 5. Cohort retention line chart
        charts.append(
            upsert_slice(
                db,
                Slice,
                admin_user,
                ds_map,
                "Cohort 用户留存率趋势（次日 / 3日 / 7日）",
                "ads_user_retention",
                "echarts_timeseries_line",
                {
                    "x_axis": "cohort_dt",
                    "time_grain_sqla": "P1D",
                    "metrics": [
                        {
                            "expressionType": "SIMPLE",
                            "column": {"column_name": "next_day_rate"},
                            "aggregate": "AVG",
                            "label": "次日留存率",
                        },
                        {
                            "expressionType": "SIMPLE",
                            "column": {"column_name": "day3_rate"},
                            "aggregate": "AVG",
                            "label": "3日留存率",
                        },
                        {
                            "expressionType": "SIMPLE",
                            "column": {"column_name": "day7_rate"},
                            "aggregate": "AVG",
                            "label": "7日留存率",
                        },
                    ],
                    "row_limit": 100,
                    "show_legend": True,
                    "markerEnabled": True,
                    "y_axis_format": ".1%",
                },
            )
        )

        # 6. Top categories table
        charts.append(
            upsert_slice(
                db,
                Slice,
                admin_user,
                ds_map,
                "热门品类 Top20 表现汇总",
                "ads_category_report",
                "table",
                {
                    "query_mode": "aggregate",
                    "groupby": ["category_id"],
                    "metrics": [
                        {
                            "expressionType": "SIMPLE",
                            "column": {"column_name": "pv"},
                            "aggregate": "SUM",
                            "label": "累计PV",
                        },
                        {
                            "expressionType": "SIMPLE",
                            "column": {"column_name": "cart_events"},
                            "aggregate": "SUM",
                            "label": "累计加购",
                        },
                        {
                            "expressionType": "SIMPLE",
                            "column": {"column_name": "buy_events"},
                            "aggregate": "SUM",
                            "label": "累计购买",
                        },
                        {
                            "expressionType": "SIMPLE",
                            "column": {"column_name": "buyer_to_pv_rate"},
                            "aggregate": "AVG",
                            "label": "平均购买转化率",
                        },
                    ],
                    "order_desc": True,
                    "row_limit": 20,
                    "include_search": True,
                    "show_cell_bars": True,
                },
            )
        )

        # 7. Data quality audit table
        charts.append(
            upsert_slice(
                db,
                Slice,
                admin_user,
                ds_map,
                "全链路数据质量稽核结果（DQ）",
                "dq_result",
                "table",
                {
                    "query_mode": "raw",
                    "all_columns": ["layer", "check_name", "status", "expected", "actual", "checked_at"],
                    "row_limit": 50,
                    "include_search": True,
                },
            )
        )

        # Build clean grid layout
        position = {
            "DASHBOARD_VERSION_KEY": "v2",
            "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
            "GRID_ID": {
                "type": "GRID",
                "id": "GRID_ID",
                "children": ["ROW-1", "ROW-2", "ROW-3", "ROW-4"],
                "parents": ["ROOT_ID"],
            },
            "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": DASHBOARD_TITLE}},
        }

        rows = [
            ("ROW-1", [(charts[0], 7), (charts[1], 5)], 50),
            ("ROW-2", [(charts[2], 7), (charts[3], 5)], 50),
            ("ROW-3", [(charts[4], 6), (charts[5], 6)], 50),
            ("ROW-4", [(charts[6], 12)], 42),
        ]

        for row_id, items, height in rows:
            child_ids = []
            for slc, width in items:
                cid = f"CHART-{slc.id}"
                child_ids.append(cid)
                position[cid] = {
                    "type": "CHART",
                    "id": cid,
                    "children": [],
                    "parents": ["ROOT_ID", "GRID_ID", row_id],
                    "meta": {
                        "chartId": slc.id,
                        "sliceName": slc.slice_name,
                        "width": width,
                        "height": height,
                    },
                }
            position[row_id] = {
                "type": "ROW",
                "id": row_id,
                "children": child_ids,
                "parents": ["ROOT_ID", "GRID_ID"],
                "meta": {"background": "BACKGROUND_TRANSPARENT"},
            }

        dash = db.session.query(Dashboard).filter_by(slug=DASHBOARD_SLUG).first()
        if dash is None:
            dash = Dashboard(
                dashboard_title=DASHBOARD_TITLE,
                slug=DASHBOARD_SLUG,
                published=True,
                position_json=json.dumps(position, ensure_ascii=False),
                slices=charts,
                owners=[admin_user] if admin_user else [],
            )
            db.session.add(dash)
        else:
            dash.dashboard_title = DASHBOARD_TITLE
            dash.published = True
            dash.position_json = json.dumps(position, ensure_ascii=False)
            dash.slices = charts

        db.session.commit()
        print(f"Dashboard ready: id={dash.id}, url=http://localhost:8088/superset/dashboard/{DASHBOARD_SLUG}/")


if __name__ == "__main__":
    main()
