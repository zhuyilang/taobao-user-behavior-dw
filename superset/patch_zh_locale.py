"""Patch Superset zh locale (messages.json + messages.po -> messages.mo) for Chinese UI buttons."""

import json
from pathlib import Path

from babel.messages import mofile, pofile


ZH_DIR = Path("/app/superset/translations/zh/LC_MESSAGES")
PO_PATH = ZH_DIR / "messages.po"
MO_PATH = ZH_DIR / "messages.mo"
JSON_PATH = ZH_DIR / "messages.json"

ZH_OVERRIDES = {
    # Top navigation & menus
    "Dashboards": "仪表盘",
    "Charts": "图表",
    "Datasets": "数据集",
    "SQL": "SQL 查询",
    "SQL Lab": "SQL 工具箱",
    "Saved queries": "已保存查询",
    "Query history": "查询历史",
    "Settings": "设置",
    "Data": "数据",
    "DATA": "数据",
    "Databases": "数据库",
    "Manage": "管理",
    "Security": "安全",
    "Info": "信息",
    "About": "关于",
    "Profile": "个人资料",
    "Logout": "退出登录",
    "SQL query": "新建 SQL 查询",
    "Chart": "新建图表",
    "Dashboard": "新建仪表盘",
    "Connect database": "连接数据库",
    "Upload CSV to database": "上传 CSV 到数据库",
    "Upload Excel to database": "上传 Excel 到数据库",
    # Dashboard header & actions
    "Edit dashboard": "编辑仪表盘",
    "Published": "已发布",
    "Draft": "草稿",
    "Save": "保存",
    "Save as": "另存为",
    "Cancel": "取消",
    "Undo": "撤销",
    "Redo": "重做",
    "Discard changes": "放弃更改",
    "Refresh dashboard": "刷新仪表盘",
    "Enter fullscreen": "全屏查看",
    "Exit fullscreen": "退出全屏",
    "Set auto-refresh interval": "设置自动刷新",
    "Edit properties": "编辑属性",
    "Edit CSS": "编辑样式",
    "Download": "下载",
    "Download as image": "下载为图片",
    "Export to YAML": "导出为 YAML",
    "Share": "分享",
    "Copy permalink to clipboard": "复制链接",
    "Share permalink by email": "邮件分享",
    "Share by email": "邮件分享",
    "Manage email report": "管理邮件报告",
    "Click to favorite/unfavorite": "收藏 / 取消收藏",
    # Native Filters sidebar
    "Filters": "筛选器",
    "Filter": "筛选器",
    "Add/Edit Filters": "添加/编辑筛选",
    "Apply filters": "应用筛选",
    "Apply": "应用",
    "Clear all": "清除所有",
    "No filter": "不限时间",
    "No Filter": "不限时间",
    "No filters": "暂无筛选条件",
    "No filters are currently added to this dashboard.": "当前仪表盘暂未添加筛选器。",
    "More filters": "更多筛选",
    "Show more...": "展开更多",
    "Show less...": "收起",
    "Collapse": "收起",
    "Expand": "展开",
    "Out of scope": "未作用范围",
    "Cross-filters": "交叉筛选",
    "%s option": "%s 个选项",
    "%s options": "%s 个选项",
    "Select ...": "请选择...",
    "Search": "搜索",
    "All": "全部",
    "Loading...": "加载中...",
    "No data": "暂无数据",
    "No results were returned for this query": "该查询暂无返回数据",
    # Chart action menus
    "Edit chart": "编辑图表",
    "Edit Chart": "编辑图表",
    "Force refresh": "强制刷新",
    "View query": "查看 SQL 查询",
    "View as table": "以表格查看",
    "View chart in Explore": "在探索器中查看",
    "Show chart": "显示图表",
    "Drill to detail": "下钻明细",
    "Drill by": "按维度下钻",
    "Export to .CSV": "导出为 CSV",
    "Export to original .CSV": "导出原始 CSV",
    "Export to pivoted .CSV": "导出透视 CSV",
    "Export to Excel": "导出为 Excel",
    "Export to .JSON": "导出为 JSON",
    "Export full CSV": "导出完整 CSV",
    "Export full Excel": "导出完整 Excel",
    "Properties": "属性",
    # Date range picker & pagination
    "Last": "最近",
    "Previous": "上一周期",
    "Custom": "自定义",
    "Advanced": "高级",
    "Next": "下一页",
    # Chart Explore, Datasets & Tables
    "Chart Source": "图表数据源",
    "Update chart": "更新图表",
    "Create chart": "创建图表",
    "View all charts": "查看全部图表类型",
    "New dataset": "新建数据集",
    "New dataset name": "新数据集名称",
    "Select schema or type to search schemas": "选择模式（数据库）或输入搜索",
    "Select table or type to search tables": "选择数据表或输入搜索",
    "Added to 1 dashboard": "已加入 1 个仪表盘",
    "Added to %s dashboards": "已加入 %s 个仪表盘",
    "Not available": "暂无",
    "N/A": "暂无",
    "Dimensions": "维度",
    "Samples": "数据样例",
    "Results": "查询结果",
    "%s row": "%s 行",
    "%s rows": "%s 行",
    "Rows": "行数",
    "Page": "页",
    "of": "共",
    "rows": "行",
    "Show": "显示",
    "entries": "条",
}


def main() -> None:
    # 1. Patch frontend messages.json
    data = json.loads(JSON_PATH.read_text(encoding="utf-8"))
    msgs = data["locale_data"]["superset"]
    for key, val in ZH_OVERRIDES.items():
        msgs[key] = [val]
    JSON_PATH.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")

    # 2. Patch backend messages.po and compile to messages.mo
    with PO_PATH.open("rb") as f:
        catalog = pofile.read_po(f, locale="zh")
    for key, val in ZH_OVERRIDES.items():
        msg = catalog.get(key)
        if msg is not None:
            msg.string = val
        else:
            catalog.add(key, string=val)
    with MO_PATH.open("wb") as f:
        mofile.write_mo(f, catalog)

    print(f"Patched {len(ZH_OVERRIDES)} zh UI strings into messages.json and messages.mo")


if __name__ == "__main__":
    main()
