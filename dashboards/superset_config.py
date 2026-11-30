"""Configuração do Superset do PI 6 (uso local, um container)."""
import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/superset.db"   # só os metadados do Superset

# Os dados só mudam quando o banco é remontado: o resultado das consultas fica em cache por 1 dia.
_CACHE = {"CACHE_TYPE": "FileSystemCache", "CACHE_DEFAULT_TIMEOUT": 86400, "CACHE_THRESHOLD": 1000}
CACHE_CONFIG = {**_CACHE, "CACHE_DIR": "/app/superset_home/cache/meta"}
DATA_CACHE_CONFIG = {**_CACHE, "CACHE_DIR": "/app/superset_home/cache/dados"}
FILTER_STATE_CACHE_CONFIG = {**_CACHE, "CACHE_DIR": "/app/superset_home/cache/filtros"}
EXPLORE_FORM_DATA_CACHE_CONFIG = {**_CACHE, "CACHE_DIR": "/app/superset_home/cache/explore"}

# Fundo do mapa do OpenStreetMap: não precisa de chave do Mapbox.
DECKGL_BASE_MAP = [["tile://https://tile.openstreetmap.org/{z}/{x}/{y}.png", "OpenStreetMap"]]

# Números e datas no padrão brasileiro.
D3_FORMAT = {"decimal": ",", "thousands": ".", "grouping": [3], "currency": ["R$ ", ""]}

# Classes 1 a 5 do índice em uma cor só, do claro ao escuro (posição baixa → alta).
EXTRA_SEQUENTIAL_COLOR_SCHEMES = [{
    "id": "pi6_azul", "label": "PI 6 — azul", "description": "", "isDiverging": False, "isDefault": True,
    "colors": ["#cde2fb", "#9ec5f4", "#6da7ec", "#3987e5", "#256abf", "#184f95", "#0d366b"],
}]

# Séries: azul = dia normal ou valor único; laranja = evento.
EXTRA_CATEGORICAL_COLOR_SCHEMES = [{
    "id": "pi6_cat", "label": "PI 6", "description": "", "isDefault": True,
    "colors": ["#2a78d6", "#eb6834", "#00b894", "#f2a600", "#6a4ce2"],
}]
