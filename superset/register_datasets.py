"""Idempotently register the dw_ads MySQL database and ADS datasets in Superset."""

import os

from superset.app import create_app

ADS_TABLES = [
    "ads_daily_overview",
    "ads_category_report",
    "ads_item_rank",
    "ads_hourly_heatmap",
    "ads_user_retention",
    "ads_retention_curve",
    "ads_user_segment",
    "ads_funnel_summary",
    "dq_result",
    "v_category_report",
    "v_item_rank",
    "v_dq_result_latest",
]


def main() -> None:
    app = create_app()
    with app.app_context():
        from superset.connectors.sqla.models import SqlaTable
        from superset.extensions import db
        from superset.models.core import Database

        user = os.getenv("MYSQL_USER", "dw")
        password = os.getenv("MYSQL_PASSWORD", "dw123456")
        database_name = os.getenv("MYSQL_DATABASE", "dw_ads")
        sqlalchemy_uri = f"mysql+pymysql://{user}:{password}@mysql:3306/{database_name}"

        database = db.session.query(Database).filter_by(database_name="taobao_dw_ads").first()
        if database is None:
            database = Database(database_name="taobao_dw_ads", sqlalchemy_uri=sqlalchemy_uri)
            db.session.add(database)
            db.session.commit()
            print("Created Superset database connection: taobao_dw_ads")
        else:
            database.sqlalchemy_uri = sqlalchemy_uri
            db.session.commit()
            print("Updated Superset database connection: taobao_dw_ads")

        for table_name in ADS_TABLES:
            dataset = (
                db.session.query(SqlaTable)
                .filter_by(table_name=table_name, database_id=database.id)
                .first()
            )
            if dataset is None:
                dataset = SqlaTable(table_name=table_name, schema=database_name, database=database)
                db.session.add(dataset)
                db.session.commit()
                print(f"Registered dataset: {table_name}")
            dataset.fetch_metadata()
            db.session.commit()
        print("All ADS datasets synced in Superset.")


if __name__ == "__main__":
    main()
