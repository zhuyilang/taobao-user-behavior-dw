"""Idempotently create ADS charts, native OLAP filters, and Dashboard for taobao-dw."""

import json

from superset.app import create_app


DASHBOARD_TITLE = "淘宝用户行为数仓多维分析看板（ADS 应用层）"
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

        # 1. Dual-axis Daily PV (left bar) & UV (right line) chart
        chart_traffic = upsert_slice(
            db,
            Slice,
            admin_user,
            ds_map,
            "每日流量趋势（PV 浏览量 与 UV 访客数 双轴）",
            "ads_daily_overview",
            "mixed_timeseries",
            {
                "x_axis": "dt",
                "granularity_sqla": "dt",
                "time_range": "No filter",
                "time_grain_sqla": "P1D",
                "adhoc_filters": [
                    {
                        "clause": "WHERE",
                        "expressionType": "SIMPLE",
                        "operator": "TEMPORAL_RANGE",
                        "subject": "dt",
                        "comparator": "No filter",
                    }
                ],
                "adhoc_filters_b": [
                    {
                        "clause": "WHERE",
                        "expressionType": "SIMPLE",
                        "operator": "TEMPORAL_RANGE",
                        "subject": "dt",
                        "comparator": "No filter",
                    }
                ],
                "metrics": [
                    {
                        "expressionType": "SIMPLE",
                        "column": {"column_name": "pv"},
                        "aggregate": "SUM",
                        "label": "PV（浏览量·左轴）",
                    }
                ],
                "metrics_b": [
                    {
                        "expressionType": "SIMPLE",
                        "column": {"column_name": "uv"},
                        "aggregate": "SUM",
                        "label": "UV（访客数·右轴）",
                    }
                ],
                "seriesType": "bar",
                "seriesTypeB": "line",
                "yAxisIndex": 0,
                "yAxisIndexB": 1,
                "y_axis_title": "PV（浏览量）",
                "y_axis_title_secondary": "UV（访客数）",
                "y_axis_title_position": "Top",
                "y_axis_title_margin": 30,
                "y_axis_format": "SMART_NUMBER",
                "y_axis_format_secondary": "SMART_NUMBER",
                "markerEnabledB": True,
                "markerSizeB": 6,
                "order_desc": False,
                "order_desc_b": False,
                "row_limit": 100,
                "row_limit_b": 100,
                "show_legend": True,
                "rich_tooltip": True,
                "truncateYAxis": False,
            },
        )

        # 2. Behavior reach funnel chart (parallel intent note in title)
        chart_funnel = upsert_slice(
            db,
            Slice,
            admin_user,
            ds_map,
            "全周期各行为触达用户规模（加购/收藏并行）",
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

        # 3. Hourly PV distribution bar chart
        chart_hourly = upsert_slice(
            db,
            Slice,
            admin_user,
            ds_map,
            "24小时分时段流量分布（PV 浏览量）",
            "ads_hourly_heatmap",
            "echarts_timeseries_bar",
            {
                "x_axis": "hr",
                "granularity_sqla": "dt",
                "time_range": "No filter",
                "adhoc_filters": [
                    {
                        "clause": "WHERE",
                        "expressionType": "SIMPLE",
                        "operator": "TEMPORAL_RANGE",
                        "subject": "dt",
                        "comparator": "No filter",
                    }
                ],
                "metrics": [
                    {
                        "expressionType": "SIMPLE",
                        "column": {"column_name": "pv"},
                        "aggregate": "SUM",
                        "label": "总浏览量（PV）",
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

        # 4. User value segment donut chart
        chart_segment = upsert_slice(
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
                "legendOrientation": "bottom",
                "legendType": "plain",
                "show_labels": True,
                "labels_outside": True,
                "label_type": "key_percent",
                "outerRadius": 66,
                "innerRadius": 38,
                "donut": True,
            },
        )

        # Set clean Chinese verbose names on key table columns
        verbose_labels = {
            "ads_user_retention": {
                "cohort_dt": "首日",
                "cohort_users": "首日用户",
                "next_day_rate": "第1日",
                "day2_rate": "第2日",
                "day3_rate": "第3日",
                "day4_rate": "第4日",
                "day5_rate": "第5日",
                "day6_rate": "第6日",
                "day7_rate": "第7日",
            },
            "ads_category_report": {"category_id": "品类编号（ID）"},
            "ads_item_rank": {"item_id": "商品编号（ID）", "category_id": "品类编号（ID）"},
            "v_dq_result_latest": {
                "run_id": "批次号",
                "layer": "分层",
                "check_name": "稽核项",
                "status": "状态",
                "expected": "期望值",
                "actual": "实际值",
                "checked_at": "稽核时间",
            },
        }
        for tbl_name, col_map in verbose_labels.items():
            ds_obj = ds_map.get(tbl_name)
            if ds_obj is None:
                continue
            for col in ds_obj.columns:
                if col.column_name in col_map:
                    col.verbose_name = col_map[col.column_name]
        db.session.flush()

        # 5. Full 1-to-7 day retention curve (complete 7-day window cohorts + overall weighted avg)
        chart_retention_curve = upsert_slice(
            db,
            Slice,
            admin_user,
            ds_map,
            "1~7日用户留存率走势（完整7日窗口）",
            "ads_retention_curve",
            "echarts_timeseries_line",
            {
                "x_axis": "day_label",
                "x_axis_sort_asc": True,
                "groupby": ["cohort_label"],
                "metrics": [
                    {
                        "expressionType": "SIMPLE",
                        "column": {"column_name": "retention_rate"},
                        "aggregate": "AVG",
                        "label": "留存率",
                    }
                ],
                "adhoc_filters": [
                    {
                        "clause": "WHERE",
                        "expressionType": "SIMPLE",
                        "operator": "IN",
                        "subject": "cohort_label",
                        "comparator": ["整体加权平均", "2017-11-25", "2017-11-26"],
                    }
                ],
                "row_limit": 100,
                "show_legend": True,
                "rich_tooltip": True,
                "markerEnabled": True,
                "markerSize": 6,
                "y_axis_format": ".1%",
                "y_axis_bounds": [0, 1],
            },
        )

        # 6. Classic Cohort 1-to-7 day retention triangle matrix (all cohorts)
        chart_retention_matrix = upsert_slice(
            db,
            Slice,
            admin_user,
            ds_map,
            "群组（Cohort）1~7日留存矩阵表（全群组）",
            "ads_user_retention",
            "table",
            {
                "query_mode": "raw",
                "granularity_sqla": "cohort_dt",
                "time_range": "No filter",
                "adhoc_filters": [
                    {
                        "clause": "WHERE",
                        "expressionType": "SIMPLE",
                        "operator": "TEMPORAL_RANGE",
                        "subject": "cohort_dt",
                        "comparator": "No filter",
                    }
                ],
                "all_columns": [
                    "cohort_dt",
                    "cohort_users",
                    "next_day_rate",
                    "day2_rate",
                    "day3_rate",
                    "day4_rate",
                    "day5_rate",
                    "day6_rate",
                    "day7_rate",
                ],
                "order_by_cols": ['["cohort_dt", true]'],
                "table_timestamp_format": "%Y-%m-%d",
                "column_config": {
                    "cohort_users": {"d3NumberFormat": ",d"},
                    "next_day_rate": {"d3NumberFormat": ".1%"},
                    "day2_rate": {"d3NumberFormat": ".1%"},
                    "day3_rate": {"d3NumberFormat": ".1%"},
                    "day4_rate": {"d3NumberFormat": ".1%"},
                    "day5_rate": {"d3NumberFormat": ".1%"},
                    "day6_rate": {"d3NumberFormat": ".1%"},
                    "day7_rate": {"d3NumberFormat": ".1%"},
                },
                "conditional_formatting": [
                    {"column": col, "operator": "None", "colorScheme": "#6EE7B7"}
                    for col in [
                        "next_day_rate",
                        "day2_rate",
                        "day3_rate",
                        "day4_rate",
                        "day5_rate",
                        "day6_rate",
                        "day7_rate",
                    ]
                ],
                "row_limit": 50,
                "include_search": False,
                "show_cell_bars": False,
            },
        )

        # 7. Top 20 categories table
        chart_category = upsert_slice(
            db,
            Slice,
            admin_user,
            ds_map,
            "热门品类前20（Top20）表现汇总",
            "ads_category_report",
            "table",
            {
                "query_mode": "aggregate",
                "granularity_sqla": "dt",
                "time_range": "No filter",
                "adhoc_filters": [
                    {
                        "clause": "WHERE",
                        "expressionType": "SIMPLE",
                        "operator": "TEMPORAL_RANGE",
                        "subject": "dt",
                        "comparator": "No filter",
                    }
                ],
                "groupby": ["category_id"],
                "metrics": [
                    {
                        "expressionType": "SIMPLE",
                        "column": {"column_name": "pv"},
                        "aggregate": "SUM",
                        "label": "累计浏览量（PV）",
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
                        "label": "日均购买转化率",
                    },
                ],
                "column_config": {
                    "日均购买转化率": {"d3NumberFormat": ".2%"},
                },
                "conditional_formatting": [
                    {"column": "累计浏览量（PV）", "operator": "None", "colorScheme": "#93C5FD"},
                    {"column": "累计加购", "operator": "None", "colorScheme": "#FCD34D"},
                    {"column": "累计购买", "operator": "None", "colorScheme": "#FDBA74"},
                    {"column": "日均购买转化率", "operator": "None", "colorScheme": "#6EE7B7"},
                ],
                "order_desc": True,
                "row_limit": 20,
                "include_search": True,
                "show_cell_bars": False,
            },
        )

        # 8. Top 20 items ranking table
        chart_item = upsert_slice(
            db,
            Slice,
            admin_user,
            ds_map,
            "热门商品前20（Top20）排行榜",
            "ads_item_rank",
            "table",
            {
                "query_mode": "aggregate",
                "granularity_sqla": "dt",
                "time_range": "No filter",
                "adhoc_filters": [
                    {
                        "clause": "WHERE",
                        "expressionType": "SIMPLE",
                        "operator": "TEMPORAL_RANGE",
                        "subject": "dt",
                        "comparator": "No filter",
                    }
                ],
                "groupby": ["item_id", "category_id"],
                "metrics": [
                    {
                        "expressionType": "SIMPLE",
                        "column": {"column_name": "pv"},
                        "aggregate": "SUM",
                        "label": "累计浏览量（PV）",
                    },
                    {
                        "expressionType": "SIMPLE",
                        "column": {"column_name": "pv_uv"},
                        "aggregate": "SUM",
                        "label": "累计日浏览访客（UV）",
                    },
                    {
                        "expressionType": "SIMPLE",
                        "column": {"column_name": "buy_events"},
                        "aggregate": "SUM",
                        "label": "累计购买",
                    },
                    {
                        "expressionType": "SIMPLE",
                        "column": {"column_name": "buyer_uv"},
                        "aggregate": "SUM",
                        "label": "累计日购买访客（UV）",
                    },
                ],
                "conditional_formatting": [
                    {"column": "累计浏览量（PV）", "operator": "None", "colorScheme": "#93C5FD"},
                    {"column": "累计购买", "operator": "None", "colorScheme": "#FDBA74"},
                ],
                "order_desc": True,
                "row_limit": 20,
                "include_search": True,
                "show_cell_bars": False,
            },
        )

        # 9. Latest batch data quality audit table (deduplicated & localized via v_dq_result_latest)
        chart_dq = upsert_slice(
            db,
            Slice,
            admin_user,
            ds_map,
            "全链路数据质量稽核结果（DQ 最新批次）",
            "v_dq_result_latest",
            "table",
            {
                "query_mode": "raw",
                "all_columns": ["run_id", "layer", "check_name", "status", "expected", "actual", "checked_at"],
                "table_timestamp_format": "%Y-%m-%d %H:%M:%S",
                "row_limit": 50,
                "include_search": True,
            },
        )

        charts = [
            chart_traffic,
            chart_funnel,
            chart_hourly,
            chart_segment,
            chart_retention_curve,
            chart_retention_matrix,
            chart_category,
            chart_item,
            chart_dq,
        ]

        # Clean up superseded legacy chart names if present
        legacy_names = [
            "每日流量趋势（PV 与 UV）",
            "每日流量趋势（PV 与 UV 双轴）",
            "全周期用户行为转化漏斗",
            "24小时分时段流量分布（PV）",
            "Cohort 用户留存率趋势（次日 / 3日 / 7日）",
            "Cohort 1~7日留存矩阵表（全群组）",
            "热门品类 Top20 表现汇总",
            "热门商品 Top20 排行榜",
            "全链路数据质量稽核结果（DQ）",
            "全链路数据质量稽核结果（最新批次 DQ）",
        ]
        for old_name in legacy_names:
            old_slc = db.session.query(Slice).filter_by(slice_name=old_name).first()
            if old_slc is not None:
                db.session.delete(old_slc)

        # Build clean 5-row grid layout
        position = {
            "DASHBOARD_VERSION_KEY": "v2",
            "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
            "GRID_ID": {
                "type": "GRID",
                "id": "GRID_ID",
                "children": ["ROW-1", "ROW-2", "ROW-3", "ROW-4", "ROW-5"],
                "parents": ["ROOT_ID"],
            },
            "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": DASHBOARD_TITLE}},
        }

        rows = [
            ("ROW-1", [(chart_traffic, 7), (chart_funnel, 5)], 50),
            ("ROW-2", [(chart_hourly, 7), (chart_segment, 5)], 50),
            ("ROW-3", [(chart_retention_curve, 5), (chart_retention_matrix, 7)], 50),
            ("ROW-4", [(chart_category, 6), (chart_item, 6)], 54),
            ("ROW-5", [(chart_dq, 12)], 44),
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

        all_chart_ids = [c.id for c in charts]

        # Interactive OLAP native filters
        native_filters = [
            {
                "id": "NATIVE_FILTER-time-range",
                "name": "分析日期范围",
                "filterType": "filter_time",
                "targets": [{}],
                "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
                "controlValues": {"enableEmptyFilter": False},
                "cascadeParentIds": [],
                "scope": {
                    "rootPath": ["ROOT_ID"],
                    "excluded": [chart_funnel.id, chart_segment.id, chart_retention_curve.id, chart_dq.id],
                },
                "chartsInScope": [
                    chart_traffic.id,
                    chart_hourly.id,
                    chart_retention_matrix.id,
                    chart_category.id,
                    chart_item.id,
                ],
                "tabsInScope": [],
                "type": "NATIVE_FILTER",
                "description": "按日期区间切片筛选流量趋势、24小时分布、留存矩阵及热门品类/商品榜单",
            },
            {
                "id": "NATIVE_FILTER-day-name",
                "name": "星期筛选（日总览）",
                "filterType": "filter_select",
                "targets": [
                    {
                        "datasetId": ds_map["ads_daily_overview"].id,
                        "column": {"name": "day_name"},
                    }
                ],
                "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
                "controlValues": {
                    "enableEmptyFilter": False,
                    "defaultToFirstItem": False,
                    "multiSelect": True,
                    "searchAllOptions": False,
                    "inverseSelection": False,
                },
                "cascadeParentIds": [],
                "scope": {
                    "rootPath": ["ROOT_ID"],
                    "excluded": [cid for cid in all_chart_ids if cid != chart_traffic.id],
                },
                "chartsInScope": [chart_traffic.id],
                "tabsInScope": [],
                "type": "NATIVE_FILTER",
                "description": "按周一至周日对比工作日与周末流量特征（作用于每日流量趋势图）",
            },
            {
                "id": "NATIVE_FILTER-time-period",
                "name": "业务时段筛选",
                "filterType": "filter_select",
                "targets": [
                    {
                        "datasetId": ds_map["ads_hourly_heatmap"].id,
                        "column": {"name": "time_period"},
                    }
                ],
                "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
                "controlValues": {
                    "enableEmptyFilter": False,
                    "defaultToFirstItem": False,
                    "multiSelect": True,
                    "searchAllOptions": False,
                    "inverseSelection": False,
                },
                "cascadeParentIds": [],
                "scope": {
                    "rootPath": ["ROOT_ID"],
                    "excluded": [cid for cid in all_chart_ids if cid != chart_hourly.id],
                },
                "chartsInScope": [chart_hourly.id],
                "tabsInScope": [],
                "type": "NATIVE_FILTER",
                "description": "按凌晨/上午/中午/下午/晚上切片查看24小时分时段流量",
            },
            {
                "id": "NATIVE_FILTER-user-segment",
                "name": "用户价值分层筛选",
                "filterType": "filter_select",
                "targets": [
                    {
                        "datasetId": ds_map["ads_user_segment"].id,
                        "column": {"name": "segment"},
                    }
                ],
                "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
                "controlValues": {
                    "enableEmptyFilter": False,
                    "defaultToFirstItem": False,
                    "multiSelect": True,
                    "searchAllOptions": False,
                    "inverseSelection": False,
                },
                "cascadeParentIds": [],
                "scope": {
                    "rootPath": ["ROOT_ID"],
                    "excluded": [cid for cid in all_chart_ids if cid != chart_segment.id],
                },
                "chartsInScope": [chart_segment.id],
                "tabsInScope": [],
                "type": "NATIVE_FILTER",
                "description": "按用户行为价值分层筛选占比分布",
            },
        ]

        # Semantic & psychological color mapping (Taobao e-commerce x analytical clarity)
        label_colors = {
            # Row 1 Left: PV (calm trust blue) vs UV (energetic Taobao orange)
            "PV（浏览量·左轴）": "#3B82F6",
            "UV（访客数·右轴）": "#FF6A00",
            # Row 1 Right: Behavior funnel (cool reach -> warm intent -> hot conversion)
            "浏览": "#60A5FA",
            "加购": "#F59E0B",
            "收藏": "#8B5CF6",
            "购买": "#EA580C",
            # Row 2 Left: 24h circadian light rhythm (night indigo -> dawn cyan -> noon green -> afternoon amber -> peak evening orange-red)
            "凌晨": "#334155",
            "上午": "#38BDF8",
            "中午": "#10B981",
            "下午": "#F59E0B",
            "晚上": "#FF5500",
            # Row 2 Right: User value hierarchy (core orange -> historical green -> opportunity amber -> passive cool gray)
            "近期购买": "#FF6A00",
            "有购买记录": "#10B981",
            "有意向未购买": "#F59E0B",
            "仅浏览": "#94A3B8",
            # Row 3 Left: 1~7d retention curve (authoritative navy avg -> emerald primary cohort -> coral secondary cohort)
            "整体加权平均": "#1D4ED8",
            "2017-11-25": "#10B981",
            "2017-11-26": "#F97316",
        }

        json_metadata = {
            "color_scheme": "supersetColors",
            "label_colors": label_colors,
            "shared_label_colors": label_colors,
            "cross_filters_enabled": True,
            "expanded_slices": {},
            "refresh_frequency": 0,
            "timed_refresh_immune_slices": [],
            "native_filter_configuration": native_filters,
            "chart_configuration": {},
        }

        dashboard_css = """
.dashboard {
  background-color: #F4F7FA;
}
.dashboard-component-chart-holder {
  border-radius: 10px;
  box-shadow: 0 2px 10px rgba(15, 23, 42, 0.05);
  border: 1px solid #E2E8F0;
  transition: box-shadow 0.2s ease;
}
.dashboard-component-chart-holder:hover {
  box-shadow: 0 6px 18px rgba(15, 23, 42, 0.08);
}
.dashboard-component-chart-holder .header-title {
  color: #0F172A;
  font-weight: 600;
  border-left: 3px solid #FF6A00;
  padding-left: 8px;
}
.dashboard-component-chart-holder table thead th {
  background-color: #F8FAFC !important;
  color: #334155 !important;
  font-weight: 600;
}
""".strip()

        dash = db.session.query(Dashboard).filter_by(slug=DASHBOARD_SLUG).first()
        if dash is None:
            dash = Dashboard(
                dashboard_title=DASHBOARD_TITLE,
                slug=DASHBOARD_SLUG,
                published=True,
                position_json=json.dumps(position, ensure_ascii=False),
                json_metadata=json.dumps(json_metadata, ensure_ascii=False),
                css=dashboard_css,
                slices=charts,
                owners=[admin_user] if admin_user else [],
            )
            db.session.add(dash)
        else:
            dash.dashboard_title = DASHBOARD_TITLE
            dash.published = True
            dash.position_json = json.dumps(position, ensure_ascii=False)
            dash.json_metadata = json.dumps(json_metadata, ensure_ascii=False)
            dash.css = dashboard_css
            dash.slices = charts

        db.session.commit()
        print(f"Dashboard ready: id={dash.id}, charts={len(charts)}, url=http://localhost:8088/superset/dashboard/{DASHBOARD_SLUG}/")


if __name__ == "__main__":
    main()
