
import os

from sqlalchemy.engine import URL


SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]


SQLALCHEMY_DATABASE_URI = URL.create(
    drivername="postgresql+psycopg2",
    username="superset_meta",
    password=os.environ["SUPERSET_META_PASSWORD"],
    host="serving-postgres",
    port=5432,
    database="superset_metadata"
).render_as_string(hide_password=False)


SQLALCHEMY_TRACK_MODIFICATIONS = False

WTF_CSRF_ENABLED = True

ROW_LIMIT = 10000

SUPERSET_WEBSERVER_TIMEOUT = 120

FEATURE_FLAGS = {
    "DASHBOARD_NATIVE_FILTERS": True
}
