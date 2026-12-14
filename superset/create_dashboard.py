"""Idempotently create ADS charts, native OLAP filters, and Dashboard for taobao-dw."""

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

        # 1. Dual-axis Daily PV (left bar) & UV (right line) chart
        chart_traffic = upsert_slice(
            db,
            Slice,
            admin_user,
            ds_map,
            "每日流量趋势（PV 与 UV 双轴）",
            "ads_daily_overview",
            "mixed_timeseries",
            {
                "x_axis": "dt",
                "time_grain_sqla": "P1D",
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

        # 5. Cohort retention line chart (NULL for incomplete observation windows)
        chart_retention = upsert_slice(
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
                "rich_tooltip": True,
                "markerEnabled": True,
                "markerSize": 6,
                "y_axis_format": ".1%",
                "y_axis_bounds": [0, 1],
            },
        )

        # 6. Top 20 categories table
        chart_category = upsert_slice(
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
                        "label": "日均购买转化率",
                    },
                ],
                "column_config": {
                    "日均购买转化率": {"d3NumberFormat": ".2%"},
                },
                "order_desc": True,
                "row_limit": 20,
                "include_search": True,
                "show_cell_bars": True,
            },
        )

        # 7. Top 20 items ranking table (newly added)
        chart_item = upsert_slice(
            db,
            Slice,
            admin_user,
            ds_map,
            "热门商品 Top20 排行榜",
            "ads_item_rank",
            "table",
            {
                "query_mode": "aggregate",
                "groupby": ["item_id", "category_id"],
                "metrics": [
                    {
                        "expressionType": "SIMPLE",
                        "column": {"column_name": "pv"},
                        "aggregate": "SUM",
                        "label": "累计PV",
                    },
                    {
                        "expressionType": "SIMPLE",
                        "column": {"column_name": "pv_uv"},
                        "aggregate": "SUM",
                        "label": "累计日浏览UV",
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
                        "label": "累计日购买UV",
                    },
                ],
                "order_desc": True,
                "row_limit": 20,
                "include_search": True,
                "show_cell_bars": True,
            },
        )

        # 8. Latest batch data quality audit table (deduplicated via v_dq_result_latest)
        chart_dq = upsert_slice(
            db,
            Slice,
            admin_user,
            ds_map,
            "全链路数据质量稽核结果（最新批次 DQ）",
            "v_dq_result_latest",
            "table",
            {
                "query_mode": "raw",
                "all_columns": ["run_id", "layer", "check_name", "status", "expected", "actual", "checked_at"],
                "row_limit": 50,
                "include_search": True,
            },
        )

        charts = [
            chart_traffic,
            chart_funnel,
            chart_hourly,
            chart_segment,
            chart_retention,
            chart_category,
            chart_item,
            chart_dq,
        ]

        # Clean up superseded legacy chart names if present
        legacy_names = [
            "每日流量趋势（PV 与 UV）",
            "全周期用户行为转化漏斗",
            "全链路数据质量稽核结果（DQ）",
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
            ("ROW-3", [(chart_retention, 12)], 48),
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

        # Interactive OLAP native filters
        native_filters = [
            {
                "id": "NATIVE_FILTER-time-range",
                "name": "分析日期范围",
                "filterType": "filter_time",
                "targets": [{}],
                "defaultDataMask": {"extraFormData": {}, "filterState": {}},
                "controlValues": {},
                "cascadeParentIds": [],
                "scope": {
                    "rootPath": ["ROOT_ID"],
                    "excluded": [chart_funnel.id, chart_segment.id, chart_dq.id],
                },
                "type": "NATIVE_FILTER",
                "description": "按日期区间切片筛选流量、时段、留存及热门榜单图表",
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
                "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
                "type": "NATIVE_FILTER",
                "description": "按周一至周日对比工作日与周末流量特征",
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
                "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
                "type": "NATIVE_FILTER",
                "description": "按凌晨/上午/中午/下午/晚上切片查看分时段流量",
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
                "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
                "type": "NATIVE_FILTER",
                "description": "按用户行为价值分层筛选占比分布",
            },
        ]

        json_metadata = {
            "color_scheme": "supersetColors",
            "cross_filters_enabled": True,
            "expanded_slices": {},
            "refresh_frequency": 0,
            "timed_refresh_immune_slices": [],
            "native_filter_configuration": native_filters,
            "chart_configuration": {},
        }

        dash = db.session.query(Dashboard).filter_by(slug=DASHBOARD_SLUG).first()
        if dash is None:
            dash = Dashboard(
                dashboard_title=DASHBOARD_TITLE,
                slug=DASHBOARD_SLUG,
                published=True,
                position_json=json.dumps(position, ensure_ascii=False),
                json_metadata=json.dumps(json_metadata, ensure_ascii=False),
                slices=charts,
                owners=[admin_user] if admin_user else [],
            )
            db.session.add(dash)
        else:
            dash.dashboard_title = DASHBOARD_TITLE
            dash.published = True
            dash.position_json = json.dumps(position, ensure_ascii=False)
            dash.json_metadata = json.dumps(json_metadata, ensure_ascii=False)
            dash.slices = charts

        db.session.commit()
        print(f"Dashboard ready: id={dash.id}, charts={len(charts)}, url=http://localhost:8088/superset/dashboard/{DASHBOARD_SLUG}/")


if __name__ == "__main__":
    main()
